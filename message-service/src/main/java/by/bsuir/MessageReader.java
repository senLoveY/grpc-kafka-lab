package by.bsuir;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;

import javax.servlet.ServletContextEvent;
import javax.servlet.ServletContextListener;
import javax.servlet.annotation.WebListener;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.List;
import java.util.Map;

@WebListener
public final class MessageReader implements ServletContextListener {
    private static final int LIMIT = 50;
    private static final TopicPartition PARTITION = new TopicPartition("lab-messages", 0);
    private final ArrayDeque<Entry> messages = new ArrayDeque<>();
    private volatile boolean ready;
    private KafkaConsumer<String, String> consumer;
    private Thread worker;

    public record Entry(long offset, String text) {}

    @Override
    public void contextInitialized(ServletContextEvent event) {
        var context = event.getServletContext();
        String bootstrap = System.getProperty("lab.kafka.bootstrap", "127.0.0.1:9092");
        consumer = new KafkaConsumer<>(Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap,
                ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false,
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 3000,
                ConsumerConfig.CLIENT_ID_CONFIG, "message-service"
        ), new StringDeserializer(), new StringDeserializer());
        context.setAttribute(MessageReader.class.getName(), this);
        worker = new Thread(() -> {
            try {
                consume();
            } catch (WakeupException ignored) {
                // Tomcat останавливает приложение.
            } catch (RuntimeException error) {
                context.log("Ошибка чтения Kafka", error);
            } finally {
                ready = false;
                consumer.close(Duration.ofSeconds(2));
            }
        }, "message-service-kafka");
        worker.setDaemon(true);
        worker.start();
    }

    private void consume() {
        consumer.assign(List.of(PARTITION));
        // При запуске читаем только хвост журнала.
        while (true) {
            try {
                var partitions = List.of(PARTITION);
                long end = consumer.endOffsets(partitions).get(PARTITION);
                long beginning = consumer.beginningOffsets(partitions).get(PARTITION);
                consumer.seek(PARTITION, Math.max(beginning, end - LIMIT));
                break;
            } catch (org.apache.kafka.common.errors.TimeoutException ignored) {
                // Брокер может запуститься позднее Tomcat.
            }
        }
        while (true) {
            var records = consumer.poll(Duration.ofMillis(500));
            synchronized (messages) {
                for (var record : records) {
                    if (messages.size() == LIMIT) messages.removeFirst();
                    messages.addLast(new Entry(record.offset(), record.value()));
                }
            }
            ready = true;
        }
    }

    public boolean ready() { return ready; }

    public List<Entry> snapshot() {
        synchronized (messages) {
            return List.copyOf(messages);
        }
    }

    @Override
    public void contextDestroyed(ServletContextEvent event) {
        if (worker == null) return;
        consumer.wakeup();
        try {
            worker.join(3000);
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
        }
    }
}
