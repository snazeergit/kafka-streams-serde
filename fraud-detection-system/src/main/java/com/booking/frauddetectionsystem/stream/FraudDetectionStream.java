package com.booking.frauddetectionsystem.stream;


import com.booking.frauddetectionsystem.event.Transaction;
import com.booking.frauddetectionsystem.serde.TransactionSerde;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.KStream;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafkaStreams;
import tools.jackson.databind.ObjectMapper;

@Configuration
@EnableKafkaStreams
@Slf4j
public class FraudDetectionStream {

    @Value("${spring.kafka.source.topic.name}")
    private String sourceTopic;

    @Value("${spring.kafka.destination.topic.name}")
    private String destinationTopic;

    @Autowired
    private ObjectMapper objectMapper;

    @Bean
    public KStream<String, Transaction> fraudDetectStream(StreamsBuilder builder) {

        //1. Read messages from the input topic
        KStream<String, Transaction> stream = builder.stream(sourceTopic, Consumed.with(Serdes.String(), new TransactionSerde()));

        //2. Process the stream to detect fraudulent transactions
        KStream<String, Transaction> fraudTransactionKStream = stream
                .filter((key, tx) -> tx.amount() > 10000)
                .peek((key, tx) -> {
                    log.warn("⚠️ FRAUD ALERT- transactionId= {}, tx={}", key, tx);
                });

        //3. Write detected fraudulent transactions to destination topic(fraudulent-topic)
        fraudTransactionKStream.to(destinationTopic);

        return fraudTransactionKStream;
    }
}
