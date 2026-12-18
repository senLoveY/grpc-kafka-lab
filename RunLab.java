import java.io.IOException;
import java.net.*;
import java.net.http.*;
import java.nio.file.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;

class RunLab {
    private static final boolean WINDOWS = System.getProperty("os.name").startsWith("Windows");
    private static final int KAFKA_PORT = Integer.getInteger("lab.kafka.port", 39110);
    private static final int CONTROLLER_PORT = Integer.getInteger("lab.controller.port", 39111);
    private static final int GRPC_PORT = Integer.getInteger("lab.grpc.port", 50051);
    private static final int HTTP_PORT = Integer.getInteger("lab.http.port", 18079);
    private static final String TOPIC = "lab-messages";
    private static final Path JAVA = Path.of(System.getProperty("java.home"), "bin", WINDOWS ? "java.exe" : "java");
    private static final Path ROOT = Path.of("").toAbsolutePath();
    private static final Path JAR = ROOT.resolve("grpc-app/target/grpc-app.jar");
    private static final Path WAR = ROOT.resolve("message-service/target/MessageService.war");
    private static final List<Process> children = new CopyOnWriteArrayList<>();
    private static final HttpClient HTTP = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(1)).build();
    private static Path run;

    public static void main(String[] args) {
        Runtime.getRuntime().addShutdownHook(new Thread(RunLab::stopChildren));
        try {
            launch(args);
        } catch (Exception error) {
            System.err.println("Ошибка запуска. " + error.getMessage());
            if (run != null) System.err.println("Журналы: " + run);
            System.exit(1);
        }
    }

    private static void launch(String[] args) throws Exception {
        var addresses = localAddresses();
        System.out.println("Локальные IPv4:");
        addresses.forEach((ip, iface) -> System.out.println("  " + ip + " (" + iface + ")"));
        var input = new Scanner(System.in);
        String mode = args.length == 0 ? ask(input, "Режим [local/server/client]", "local") : args[0];
        if (!Set.of("local", "server", "client").contains(mode) || args.length > 2
                || (mode.equals("local") && args.length == 2)) {
            throw new IllegalArgumentException("java RunLab.java [local | server [свой IPv4] | client [IPv4 сервера]]");
        }
        InetAddress ip = InetAddress.getLoopbackAddress();
        if (!mode.equals("local")) {
            String address = args.length == 2 ? args[1] : ask(input, mode.equals("server")
                    ? "IPv4 этого ноутбука для Kafka" : "IPv4 ноутбука с Kafka и gRPC", "");
            ip = parseIpv4(address);
            if (mode.equals("server") && !addresses.containsKey(ip.getHostAddress())) {
                throw new IllegalArgumentException("Укажи один из IPv4 этого ноутбука, показанных выше.");
            }
        }

        boolean server = !mode.equals("client");
        boolean client = !mode.equals("server");
        requireFile(JAR);
        requireDirectory(JAR.getParent().resolve("lib"));
        if (client) requireFile(WAR);
        if (server) {
            checkFree(KAFKA_PORT);
            checkFree(CONTROLLER_PORT);
            checkFree(GRPC_PORT);
        }
        if (client) checkFree(HTTP_PORT);

        run = Files.createTempDirectory("grpc-kafka-lab-");
        System.out.println("Журналы: " + run);
        String host = mode.equals("local") ? "127.0.0.1" : ip.getHostAddress();
        if (server) {
            startKafka(host);
            var grpc = start("grpc", List.of(JAVA.toString(), "-Dlab.grpc.port=" + GRPC_PORT,
                    "-jar", JAR.toString(), "server", host + ":" + KAFKA_PORT), Map.of());
            waitTcp("gRPC", "127.0.0.1", GRPC_PORT, grpc);
            System.out.printf("Kafka: %s:%d · gRPC: %s:%d%n", host, KAFKA_PORT, host, GRPC_PORT);
        }
        if (client) {
            waitTcp("Kafka", host, KAFKA_PORT, null);
            waitTcp("gRPC", host, GRPC_PORT, null);
            startTomcat(host);
            var command = List.of(JAVA.toString(), "-jar", JAR.toString(), "client", host + ":" + GRPC_PORT);
            var console = new ProcessBuilder(command).inheritIO().start();
            children.add(console);
            if (console.waitFor() != 0) System.err.println("gRPC-клиент завершился с ошибкой.");
            System.out.println("Повторная отправка: java -jar grpc-app/target/grpc-app.jar client " + host + ":" + GRPC_PORT);
        }
        System.out.println("Сервисы работают. Ctrl+C завершает запущенные этим скриптом процессы.");
        new CountDownLatch(1).await();
    }

    private static void startKafka(String host) throws Exception {
        Path kafka = homePath("KAFKA_HOME", "Kafka-Lab4", "C:\\Kafka");
        Path storage = script(kafka, "kafka-storage", true);
        Path topics = script(kafka, "kafka-topics", true);
        Path broker = script(kafka, "kafka-server-start", true);
        Path data = ROOT.resolve("kafka/launcher-data");
        Path config = run.resolve("kafka.properties");
        String settings = Files.readString(ROOT.resolve("kafka/server.example.properties"))
                .replace("0.0.0.0:9092", host + ":" + KAFKA_PORT)
                .replace("advertised.listeners=PLAINTEXT://127.0.0.1:9092",
                        "advertised.listeners=PLAINTEXT://" + host + ":" + KAFKA_PORT)
                .replace(":19092", ":" + CONTROLLER_PORT)
                .replace("./kafka/data", kafkaPropertiesPath(data));
        Files.writeString(config, settings);
        if (!Files.isRegularFile(data.resolve("meta.properties"))) {
            var uuid = start("kafka-id", command(storage, "random-uuid"), Map.of());
            String clusterId = Files.readAllLines(checkedLog(uuid, "kafka-id")).stream()
                    .filter(line -> line.matches("[A-Za-z0-9_-]{22}")).findFirst()
                    .orElseThrow(() -> new IOException("Не удалось получить ID кластера."));
            checkedLog(start("kafka-format", command(storage, "format", "-t", clusterId, "-c", config.toString()),
                    Map.of()), "kafka-format");
        }
        var process = start("kafka", command(broker, config.toString()),
                Map.of("LOG_DIR", run.toString(), "KAFKA_HEAP_OPTS", "-Xms128m -Xmx384m"));
        waitTcp("Kafka", host, KAFKA_PORT, process);
        checkedLog(start("kafka-topic", command(topics, "--bootstrap-server", host + ":" + KAFKA_PORT,
                "--create", "--if-not-exists", "--topic", TOPIC, "--partitions", "1", "--replication-factor", "1"),
                Map.of()), "kafka-topic");
    }

    private static String kafkaPropertiesPath(Path path) {
        // Java Properties читает файл Kafka как ISO-8859-1.
        var escaped = new StringBuilder();
        for (char ch : path.toString().replace('\\', '/').toCharArray()) {
            if (ch < 32 || ch > 126) escaped.append(String.format("\\u%04x", (int) ch));
            else escaped.append(ch);
        }
        return escaped.toString();
    }

    private static void startTomcat(String host) throws Exception {
        Path tomcat = homePath("CATALINA_HOME", "Tomcat9-Lab4", "C:\\Tomcat9");
        Path catalina = script(tomcat, "catalina", false);
        Path base = run.resolve("tomcat");
        try (var files = Files.walk(tomcat.resolve("conf"))) {
            for (Path path : files.toList()) {
                Path target = base.resolve(tomcat.relativize(path));
                if (Files.isDirectory(path)) Files.createDirectories(target);
                else Files.copy(path, target);
            }
        }
        Path config = base.resolve("conf/server.xml");
        String xml = Files.readString(config)
                .replaceFirst("(<Server\\s+port=\")-?\\d+", "$1-1")
                .replaceFirst("(?<connector><Connector\\s+port=\")\\d+(?=\"\\s+protocol=\"HTTP/1\\.1\")", "${connector}" + HTTP_PORT);
        Files.writeString(config, xml);
        for (String folder : List.of("logs", "temp", "work", "webapps")) Files.createDirectories(base.resolve(folder));
        Files.copy(WAR, base.resolve("webapps/MessageService.war"));
        var process = start("tomcat", command(catalina, "run"), Map.of(
                "CATALINA_HOME", tomcat.toString(), "CATALINA_BASE", base.toString(),
                "CATALINA_OPTS", "-Dlab.kafka.bootstrap=" + host + ":" + KAFKA_PORT));
        String url = "http://127.0.0.1:" + HTTP_PORT + "/MessageService/api/messages";
        var request = HttpRequest.newBuilder(URI.create(url)).timeout(Duration.ofSeconds(1)).build();
        for (int attempt = 0; attempt < 45 && process.isAlive(); attempt++) {
            try {
                if (HTTP.send(request, HttpResponse.BodyHandlers.discarding()).statusCode() == 200) {
                    System.out.println("REST: " + url);
                    return;
                }
            } catch (IOException ignored) {
                // Tomcat ещё запускается.
            }
            Thread.sleep(500);
        }
        throw new IOException("REST не готов. Проверь tomcat.log и подключение к Kafka.");
    }

    private static Map<String, String> localAddresses() throws SocketException {
        var result = new LinkedHashMap<String, String>();
        for (var iface : Collections.list(NetworkInterface.getNetworkInterfaces())) {
            if (!iface.isUp() || iface.isLoopback()) continue;
            for (var addr : Collections.list(iface.getInetAddresses())) {
                if (addr instanceof Inet4Address && !addr.isLinkLocalAddress()) {
                    result.put(addr.getHostAddress(), iface.getDisplayName());
                }
            }
        }
        return result;
    }

    private static String ask(Scanner scanner, String label, String fallback) {
        System.out.print(label + ": ");
        String answer = scanner.hasNextLine() ? scanner.nextLine().strip() : "";
        return answer.isEmpty() ? fallback : answer;
    }

    private static InetAddress parseIpv4(String value) throws IOException {
        if (!value.matches("[0-9]{1,3}(\\.[0-9]{1,3}){3}")) {
            throw new IOException("Введи IPv4, например 192.168.1.20.");
        }
        return InetAddress.getByName(value);
    }

    private static void requireFile(Path path) throws IOException {
        if (!Files.isRegularFile(path)) throw new IOException("Файл не найден: " + path
                + ". Проверь путь или собери проект через mvn clean package.");
    }

    private static void requireDirectory(Path path) throws IOException {
        if (!Files.isDirectory(path)) throw new IOException("Нет папки " + path + ". Собери проект через mvn clean package.");
    }

    private static Path homePath(String variable, String macDefault, String winDefault) {
        String value = System.getenv(variable);
        return (value != null && !value.isBlank() ? Path.of(value) : WINDOWS ? Path.of(winDefault)
                : Path.of(System.getProperty("user.home"), macDefault)).toAbsolutePath();
    }

    private static Path script(Path home, String file, boolean kafka) throws IOException {
        Path path = home.resolve(WINDOWS && kafka ? "bin/windows" : "bin")
                .resolve(file + (WINDOWS ? ".bat" : ".sh"));
        requireFile(path);
        return path;
    }

    private static List<String> command(Path script, String... args) {
        var command = new ArrayList<String>();
        if (WINDOWS) command.addAll(List.of("cmd.exe", "/d", "/c", "call"));
        command.add(script.toString());
        command.addAll(List.of(args));
        return command;
    }

    private static Process start(String name, List<String> command, Map<String, String> extra) throws IOException {
        var builder = new ProcessBuilder(command).directory(ROOT.toFile()).redirectErrorStream(true)
                .redirectOutput(run.resolve(name + ".log").toFile());
        builder.environment().put("JAVA_HOME", System.getProperty("java.home"));
        builder.environment().putAll(extra);
        var process = builder.start();
        children.add(process);
        return process;
    }

    private static Path checkedLog(Process process, String name) throws Exception {
        Path log = run.resolve(name + ".log");
        if (!process.waitFor(40, java.util.concurrent.TimeUnit.SECONDS) || process.exitValue() != 0) {
            throw new IOException("Команда завершилась с ошибкой или тайм-аутом. Журнал: " + log);
        }
        return log;
    }

    private static void checkFree(int port) throws IOException {
        try (var socket = new ServerSocket()) {
            socket.setReuseAddress(true);
            socket.bind(new InetSocketAddress(port));
        } catch (BindException error) {
            throw new IOException("Порт " + port + " уже занят. Останови предыдущий запуск или укажи другой порт.");
        }
    }

    private static void waitTcp(String name, String host, int port, Process process) throws Exception {
        for (int attempt = 0; attempt < 35 && (process == null || process.isAlive()); attempt++) {
            try (var socket = new Socket()) {
                socket.connect(new InetSocketAddress(host, port), 350);
                return;
            } catch (IOException ignored) {
                Thread.sleep(300);
            }
        }
        throw new IOException(name + " недоступен по " + host + ":" + port);
    }

    private static void stopChildren() {
        for (int i = children.size() - 1; i >= 0; i--) {
            Process child = children.get(i);
            child.descendants().forEach(ProcessHandle::destroy);
            child.destroy();
        }
    }
}
