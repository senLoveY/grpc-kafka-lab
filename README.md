# Поток gRPC → Kafka → REST

Клиент открывает один поток gRPC, отправляет по сообщению на строку и получает итоговое число записей, подтверждённых Kafka. Сервис в Tomcat читает партицию 0 топика `lab-messages` и возвращает последние 50 сообщений в JSON. В ответе видны текст и смещение каждой записи.

| Ноутбук | Процессы |
| --- | --- |
| 1 | Kafka 3.7.2 и gRPC-сервер |
| 2 | Консольный gRPC-клиент и Tomcat 9 с приложением MessageService |

## Сборка

Нужны JDK 17 и Maven. На первом ноутбуке понадобится распакованная Kafka 3.7.2, на втором — Tomcat 9. В IDEA откройте корневой `pom.xml` как Maven-проект, выберите JDK 17 и запустите цель `package`. Из терминала можно выполнить:

```sh
mvn clean package
```

Первому ноутбуку нужны `grpc-app/target/grpc-app.jar` и папка `grpc-app/target/lib` рядом с JAR. Второму нужны те же JAR и `lib`, а также `message-service/target/MessageService.war`. При сборке Maven скачивает зависимости. Для следующего запуска достаточно собранных файлов.

## Ноутбук 1

1. Подключите оба ноутбука к одной сети. Узнайте IPv4 первого ноутбука. Ниже `192.168.1.20` — пример.
2. Скопируйте `kafka/server.example.properties` в `kafka/server.properties`. В строке `advertised.listeners` замените `127.0.0.1` на IPv4 первого ноутбука. Адрес контроллера оставьте как есть.
3. Откройте терминал в корне этого репозитория. Подставьте путь к вашей Kafka в `KAFKA_DIR`. При первом запуске подготовьте хранилище.

```sh
KAFKA_DIR="$HOME/Kafka-Lab4"
CLUSTER_ID=$("$KAFKA_DIR/bin/kafka-storage.sh" random-uuid)
"$KAFKA_DIR/bin/kafka-storage.sh" format -t "$CLUSTER_ID" -c kafka/server.properties
"$KAFKA_DIR/bin/kafka-server-start.sh" kafka/server.properties
```

При повторном запуске достаточно последней команды. Оставьте терминал открытым. В другом терминале из корня проекта создайте топик и запустите gRPC:

```sh
KAFKA_DIR="$HOME/Kafka-Lab4"
"$KAFKA_DIR/bin/kafka-topics.sh" --bootstrap-server 127.0.0.1:9092 --create --if-not-exists --topic lab-messages --partitions 1 --replication-factor 1
java -jar grpc-app/target/grpc-app.jar server 127.0.0.1:9092
```

На Windows используйте соответствующие команды `kafka-storage.bat`, `kafka-server-start.bat` и `kafka-topics.bat` из каталога `bin\windows`. Идентификатор из команды `random-uuid` можно вручную подставить в `format -t`.

## Ноутбук 2

1. Положите `MessageService.war` в `webapps` Tomcat 9.
2. Перед запуском Tomcat задайте адрес брокера. В примерах замените IP адресом первого ноутбука.

macOS или Linux:

```sh
export CATALINA_OPTS="-Dlab.kafka.bootstrap=192.168.1.20:9092"
"$CATALINA_HOME/bin/catalina.sh" run
```

PowerShell:

```powershell
$env:CATALINA_OPTS = "-Dlab.kafka.bootstrap=192.168.1.20:9092"
& "$env:CATALINA_HOME\bin\catalina.bat" run
```

`CATALINA_HOME` должен указывать на каталог Tomcat. Можно также подставить полный путь к скрипту. Откройте отдельный терминал, запустите gRPC-клиент и введите несколько строк.

```text
java -jar grpc-app/target/grpc-app.jar client 192.168.1.20:50051
Первое сообщение
Второе сообщение
/end
```

REST-адрес при стандартном порту Tomcat — [http://localhost:8080/MessageService/api/messages](http://localhost:8080/MessageService/api/messages). Если у вашего Tomcat порт 8079, замените 8080 на 8079.

```json
[
  {"offset":0,"text":"Первое сообщение"},
  {"offset":1,"text":"Второе сообщение"}
]
```

Смещения могут начаться с другого числа при повторном показе. Если Tomcat отвечает HTTP 503, проверьте адрес Kafka, наличие топика и доступность TCP-портов 9092 и 50051 на первом ноутбуке. Используйте доверенную локальную сеть, поскольку учебный Kafka и gRPC используют соединения без TLS. В случае ошибки в середине потока уже подтверждённые Kafka записи сохраняются.
