# Поток gRPC → Kafka → REST

Клиент отправляет строки одним потоком gRPC. Сервер записывает их в топик `lab-messages` и возвращает число записей, подтверждённых Kafka. Сервис в Tomcat читает партицию 0 и отдаёт до 50 последних сообщений с их смещениями.

| Ноутбук | Процессы |
| --- | --- |
| 1 | Kafka 3.7.2 и gRPC-сервер |
| 2 | Консольный gRPC-клиент и Tomcat 9 с приложением MessageService |

## Быстрый запуск

Сначала соберите проект один раз через `mvn clean package`. Затем из корня проекта запустите помощник под JDK 17. Команды одинаковые в терминале macOS и Windows PowerShell.

| Команда | Что запускает |
| --- | --- |
| `java RunLab.java local` | Kafka, gRPC-сервер, REST и консольный клиент на одном ноутбуке |
| `java RunLab.java server` | Kafka и gRPC на первом ноутбуке. Введите один из IPv4, показанных при старте |
| `java RunLab.java client` | REST и консольный клиент на втором ноутбуке. Введите IPv4, выбранный на первом |

Можно передать IP как второй аргумент, например `java RunLab.java client 192.168.1.20`. Без аргументов помощник предложит выбрать режим. Пути по умолчанию — `~/Kafka-Lab4` и `~/Tomcat9-Lab4` на macOS, `C:\Kafka` и `C:\Tomcat9` на Windows. Для своих путей укажите переменные `KAFKA_HOME` и `CATALINA_HOME` перед командой.

Для быстрого запуска Kafka слушает порт **39110**, gRPC — **50051**, REST — **18079**. При работе на двух ноутбуках с второго должны быть доступны порты 39110 и 50051 первого. После отправки и команды `/end` откройте [REST-ответ](http://127.0.0.1:18079/MessageService/api/messages). Процессы останутся открытыми до Ctrl+C. Путь к журналам выводится при старте. Данные этого запуска хранятся в `kafka/launcher-data/`.

Если ранний запуск ещё занимает один из портов, сначала остановите его. Порты можно переопределить свойствами JVM `lab.kafka.port`, `lab.controller.port`, `lab.grpc.port` и `lab.http.port`. На двух ноутбуках задайте одинаковые порты Kafka и gRPC.

## Перед запуском

На обоих ноутбуках нужны JDK 17 и Maven. На первом распакуйте Kafka 3.7.2, на втором — Tomcat 9. Подключите ноутбуки к одной сети. Все команды выполняйте из корня проекта, где лежит `pom.xml`. Команды для Windows рассчитаны на PowerShell.

### Сборка на macOS

```bash
export JAVA_HOME="$(/usr/libexec/java_home -v 17)"
export PATH="$JAVA_HOME/bin:$PATH"
java -version
mvn -version
mvn clean package
```

### Сборка на Windows

```powershell
$env:JAVA_HOME = 'C:\Java\jdk-17' # Укажите путь к своему JDK
$env:Path = "$env:JAVA_HOME\bin;$env:Path"
java -version
mvn -version
mvn clean package
```

В IntelliJ IDEA также можно открыть корневой `pom.xml` как Maven-проект, выбрать JDK 17 и запустить цель `package`. Достаточно собрать проект один раз. При переносе файлов сохраните пути `grpc-app/target/grpc-app.jar`, `grpc-app/target/lib/` и `message-service/target/MessageService.war`. Папка `lib` должна лежать рядом с JAR.

## Ноутбук 1 — Kafka и gRPC-сервер

### macOS

Узнайте IPv4 интерфейса Wi-Fi. Если он называется иначе, посмотрите адрес в настройках сети macOS.

```bash
ipconfig getifaddr en0
```

В первом терминале задайте путь к Kafka и подставьте свой IPv4 вместо `192.168.1.20`.

```bash
export JAVA_HOME="$(/usr/libexec/java_home -v 17)"
KAFKA_DIR="$HOME/Kafka-Lab4"
BROKER_IP="192.168.1.20"
sed "s|^advertised.listeners=.*|advertised.listeners=PLAINTEXT://${BROKER_IP}:9092|" \
  kafka/server.example.properties > kafka/server.properties

# Только при первом запуске с пустой папкой kafka/data
CLUSTER_ID=$("$KAFKA_DIR/bin/kafka-storage.sh" random-uuid)
"$KAFKA_DIR/bin/kafka-storage.sh" format -t "$CLUSTER_ID" -c kafka/server.properties

"$KAFKA_DIR/bin/kafka-server-start.sh" kafka/server.properties
```

Оставьте Kafka запущенной. Во втором терминале создайте топик и запустите gRPC-сервер.

```bash
export JAVA_HOME="$(/usr/libexec/java_home -v 17)"
KAFKA_DIR="$HOME/Kafka-Lab4"
"$KAFKA_DIR/bin/kafka-topics.sh" --bootstrap-server 127.0.0.1:9092 --create --if-not-exists --topic lab-messages --partitions 1 --replication-factor 1
"$JAVA_HOME/bin/java" -jar grpc-app/target/grpc-app.jar server 127.0.0.1:9092
```

### Windows

Посмотрите IPv4 адаптера, подключённого к общей сети.

```powershell
ipconfig
```

В первом окне PowerShell укажите пути к JDK и Kafka и подставьте свой IPv4.

```powershell
$env:JAVA_HOME = 'C:\Java\jdk-17'
$KafkaDir = 'C:\Kafka'
$BrokerIp = '192.168.1.20'
(Get-Content 'kafka\server.example.properties') -replace '^advertised\.listeners=.*', "advertised.listeners=PLAINTEXT://${BrokerIp}:9092" |
    Set-Content -Encoding ascii 'kafka\server.properties'

# Только при первом запуске с пустой папкой kafka\data
$ClusterId = & "$KafkaDir\bin\windows\kafka-storage.bat" random-uuid
if ($LASTEXITCODE -ne 0) { throw 'Не удалось получить ID кластера' }
$ClusterId = ($ClusterId | Select-Object -Last 1).Trim()
& "$KafkaDir\bin\windows\kafka-storage.bat" format -t $ClusterId -c 'kafka\server.properties'

& "$KafkaDir\bin\windows\kafka-server-start.bat" 'kafka\server.properties'
```

Оставьте Kafka запущенной. Во втором окне PowerShell создайте топик и запустите gRPC-сервер.

```powershell
$env:JAVA_HOME = 'C:\Java\jdk-17'
$KafkaDir = 'C:\Kafka'
& "$KafkaDir\bin\windows\kafka-topics.bat" --bootstrap-server 127.0.0.1:9092 --create --if-not-exists --topic lab-messages --partitions 1 --replication-factor 1
& "$env:JAVA_HOME\bin\java.exe" -jar 'grpc-app\target\grpc-app.jar' server 127.0.0.1:9092
```

При повторном запуске пропустите команды `random-uuid` и `format`. Если IPv4 поменялся, обновите `kafka/server.properties` и перезапустите Kafka.

## Ноутбук 2 — Tomcat и консольный клиент

### macOS

Подставьте путь к Tomcat 9 и IPv4 первого ноутбука. Если Tomcat уже работает, остановите его перед новым запуском с параметром Kafka.

```bash
export JAVA_HOME="$(/usr/libexec/java_home -v 17)"
TOMCAT_DIR="$HOME/Tomcat9-Lab4"
BROKER_IP="192.168.1.20"
cp message-service/target/MessageService.war "$TOMCAT_DIR/webapps/"
export CATALINA_OPTS="-Dlab.kafka.bootstrap=${BROKER_IP}:9092"
"$TOMCAT_DIR/bin/catalina.sh" run
```

В другом терминале запустите клиент с тем же IP.

```bash
BROKER_IP="192.168.1.20"
"$(/usr/libexec/java_home -v 17)/bin/java" -jar grpc-app/target/grpc-app.jar client "${BROKER_IP}:50051"
```

### Windows

Подставьте пути к JDK и Tomcat 9 и IPv4 первого ноутбука. Если Tomcat уже работает, остановите его перед новым запуском с параметром Kafka.

```powershell
$env:JAVA_HOME = 'C:\Java\jdk-17'
$TomcatDir = 'C:\Tomcat9'
$BrokerIp = '192.168.1.20'
Copy-Item 'message-service\target\MessageService.war' "$TomcatDir\webapps\"
$env:CATALINA_OPTS = "-Dlab.kafka.bootstrap=${BrokerIp}:9092"
& "$TomcatDir\bin\catalina.bat" run
```

В другом окне PowerShell запустите клиент с тем же IP.

```powershell
$env:JAVA_HOME = 'C:\Java\jdk-17'
$BrokerIp = '192.168.1.20'
& "$env:JAVA_HOME\bin\java.exe" -jar 'grpc-app\target\grpc-app.jar' client "${BrokerIp}:50051"
```

## Проверка на втором ноутбуке

Введите в консоль клиента две строки и команду завершения потока.

```text
Первое сообщение
Второе сообщение
/end
```

Клиент выводит `Kafka подтвердила записей: 2`. Проверьте REST-запросом. Если у Tomcat порт `8079`, замените `8080` в команде.

**macOS**

```bash
curl -fsS http://localhost:8080/MessageService/api/messages
```

**Windows**

```powershell
Invoke-RestMethod 'http://localhost:8080/MessageService/api/messages'
```

Ответ для пустого ранее топика выглядит так.

```json
[
  {"offset":0,"text":"Первое сообщение"},
  {"offset":1,"text":"Второе сообщение"}
]
```

Если чат уже использовали, смещения могут быть другими. При тайм-ауте или HTTP 503 проверьте доступность портов с ноутбука 2 и наличие топика `lab-messages`.

**macOS**

```bash
nc -G 3 -vz 192.168.1.20 9092
nc -G 3 -vz 192.168.1.20 50051
```

**Windows**

```powershell
Test-NetConnection 192.168.1.20 -Port 9092
Test-NetConnection 192.168.1.20 -Port 50051
```

Для демонстрации используйте доверенную локальную сеть. Kafka и gRPC здесь работают без TLS. В случае ошибки в середине потока записи, которые Kafka уже подтвердила, сохраняются.
