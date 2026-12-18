package by.bsuir;

import by.bsuir.proto.Message;
import by.bsuir.proto.MessageStreamGrpc;
import by.bsuir.proto.UploadResult;
import io.grpc.ManagedChannelBuilder;
import io.grpc.ServerBuilder;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Map;
import java.util.Scanner;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

public final class GrpcApp {
    private static final String TOPIC = "lab-messages";
    private static final int PORT = Integer.getInteger("lab.grpc.port", 50051);

    public static void main(String[] args) throws Exception {
        if (args.length != 2 || !(args[0].equals("server") || args[0].equals("client"))) {
            System.err.println("server <Kafka host:port> | client <gRPC host:port>");
            System.exit(2);
        }
        if (args[0].equals("server")) serve(args[1]);
        else upload(args[1]);
    }

    private static void serve(String bootstrap) throws Exception {
        var producer = new KafkaProducer<>(Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap,
                ProducerConfig.ACKS_CONFIG, "all",
                ProducerConfig.MAX_BLOCK_MS_CONFIG, 3000,
                ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 5000,
                ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 10000
        ), new StringSerializer(), new StringSerializer());
        var server = ServerBuilder.forPort(PORT)
                .maxInboundMessageSize(8192)
                .addService(new UploadService(producer))
                .build();
        var shutdown = new Thread(() -> {
            server.shutdownNow();
            producer.close(Duration.ofSeconds(2));
        });
        try {
            server.start();
            Runtime.getRuntime().addShutdownHook(shutdown);
            System.out.printf("gRPC :%d · Kafka %s · %s%n", PORT, bootstrap, TOPIC);
            server.awaitTermination();
        } finally {
            server.shutdownNow();
            producer.close(Duration.ofSeconds(2));
        }
    }

    private static void upload(String target) throws Exception {
        var channel = ManagedChannelBuilder.forTarget(target).usePlaintext().build();
        var result = new CompletableFuture<UploadResult>();
        try {
            var stream = MessageStreamGrpc.newStub(channel).withDeadlineAfter(5, TimeUnit.MINUTES)
                    .upload(new StreamObserver<>() {
                        public void onNext(UploadResult value) { result.complete(value); }
                        public void onError(Throwable error) { result.completeExceptionally(error); }
                        public void onCompleted() {}
                    });

            System.out.println("Вводи по сообщению на строку. /end завершает поток.");
            try (var input = new Scanner(System.in, StandardCharsets.UTF_8)) {
                while (!result.isDone() && input.hasNextLine()) {
                    String line = input.nextLine().strip();
                    if (line.equals("/end")) break;
                    if (!line.isEmpty()) stream.onNext(Message.newBuilder().setText(line).build());
                }
            }
            if (!result.isDone()) stream.onCompleted();
            System.out.println("Kafka подтвердила записей: " + result.get(15, TimeUnit.SECONDS).getPublished());
        } finally {
            channel.shutdownNow();
        }
    }

    private static final class UploadService extends MessageStreamGrpc.MessageStreamImplBase {
        private final KafkaProducer<String, String> producer;

        private UploadService(KafkaProducer<String, String> producer) {
            this.producer = producer;
        }

        @Override
        public StreamObserver<Message> upload(StreamObserver<UploadResult> reply) {
            return new StreamObserver<>() {
                private int published;
                private boolean ended;

                @Override
                public void onNext(Message message) {
                    if (ended) return;
                    String text = message.getText().strip();
                    if (text.isEmpty() || text.length() > 500) {
                        fail(Status.INVALID_ARGUMENT.withDescription("Ожидается от 1 до 500 символов"));
                        return;
                    }
                    try {
                        producer.send(new ProducerRecord<>(TOPIC, text)).get();
                        published++;
                    } catch (InterruptedException error) {
                        Thread.currentThread().interrupt();
                        fail(Status.CANCELLED);
                    } catch (ExecutionException | RuntimeException error) {
                        System.err.println("Kafka: " + error);
                        fail(Status.UNAVAILABLE.withDescription("Kafka не подтвердила запись. Уже подтверждено: " + published));
                    }
                }

                @Override
                public void onError(Throwable error) {
                    ended = true;
                }

                @Override
                public void onCompleted() {
                    if (ended) return;
                    ended = true;
                    reply.onNext(UploadResult.newBuilder().setPublished(published).build());
                    reply.onCompleted();
                }

                private void fail(Status status) {
                    ended = true;
                    reply.onError(status.asRuntimeException());
                }
            };
        }
    }
}
