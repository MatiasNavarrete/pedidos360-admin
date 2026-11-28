package com.example.admin_service.config;

import com.example.admin_service.dto.AdminEventoDto;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.ConsumerRecordRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.serializer.ErrorHandlingDeserializer;
import org.springframework.kafka.support.serializer.JacksonJsonDeserializer;
import org.springframework.util.backoff.FixedBackOff;

import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;

@Configuration
@EnableKafka
public class KafkaConsumerConfig {

    private static final Logger log = LoggerFactory.getLogger(KafkaConsumerConfig.class);

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    @Value("${app.kafka.consumer.group-id}")
    private String groupIdPorDefecto;

    @Value("${app.kafka.topicos.dlt}")
    private String topicoDlt;

    private Map<String, Object> propiedadesBase() {
        Map<String, Object> p = new HashMap<>();
        p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        p.put(ConsumerConfig.GROUP_ID_CONFIG, groupIdPorDefecto);
        p.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        p.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        p.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 50);
        p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        return p;
    }

    // ---------- Fábrica tipada (AdminEventoDto) -> nombre por defecto ----------

    @Bean
    public ConsumerFactory<String, AdminEventoDto> adminEventoConsumerFactory() {
        Map<String, Object> p = propiedadesBase();
        p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ErrorHandlingDeserializer.class);
        p.put(ErrorHandlingDeserializer.VALUE_DESERIALIZER_CLASS, JacksonJsonDeserializer.class);
        p.put("spring.json.value.default.type", AdminEventoDto.class.getName());
        p.put("spring.json.use.type.headers", false);
        p.put("spring.json.trusted.packages", "com.example.*");
        return new DefaultKafkaConsumerFactory<>(p);
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, AdminEventoDto> kafkaListenerContainerFactory() {
        ConcurrentKafkaListenerContainerFactory<String, AdminEventoDto> f =
                new ConcurrentKafkaListenerContainerFactory<>();
        f.setConsumerFactory(adminEventoConsumerFactory());
        f.setCommonErrorHandler(kafkaErrorHandler());
        return f;
    }

    // ---------- Fábrica String (JSON crudo: auditoría y puente a Azure) ----------

    @Bean
    public ConsumerFactory<String, String> stringConsumerFactory() {
        Map<String, Object> p = propiedadesBase();
        p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        return new DefaultKafkaConsumerFactory<>(p);
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, String> stringKafkaListenerContainerFactory() {
        ConcurrentKafkaListenerContainerFactory<String, String> f =
                new ConcurrentKafkaListenerContainerFactory<>();
        f.setConsumerFactory(stringConsumerFactory());
        f.setCommonErrorHandler(kafkaErrorHandler());
        return f;
    }

    // ---------- Manejo de errores: 3 reintentos y luego DLT + log ----------

    @Bean
    public DefaultErrorHandler kafkaErrorHandler() {
        Map<String, Object> cfg = new HashMap<>();
        cfg.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        cfg.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        cfg.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        cfg.put(ProducerConfig.ACKS_CONFIG, "all");
        KafkaTemplate<String, String> dltTemplate =
                new KafkaTemplate<>(new DefaultKafkaProducerFactory<>(cfg));

        ConsumerRecordRecoverer recoverer = (record, ex) -> {
            Throwable causa = ex.getCause() != null ? ex.getCause() : ex;
            String clave = record.key() == null ? null : String.valueOf(record.key());
            log.error("Mensaje enviado a DLT. origen={} particion={} offset={} clave={} tipoError={} causa={}",
                    record.topic(), record.partition(), record.offset(), clave,
                    causa.getClass().getSimpleName(), causa.getMessage());

            ProducerRecord<String, String> dlt =
                    new ProducerRecord<>(topicoDlt, null, clave, String.valueOf(record.value()));
            dlt.headers().add("x-origen-topic", record.topic().getBytes(StandardCharsets.UTF_8));
            dlt.headers().add("x-origen-offset", String.valueOf(record.offset()).getBytes(StandardCharsets.UTF_8));
            dlt.headers().add("x-tipo-error", causa.getClass().getSimpleName().getBytes(StandardCharsets.UTF_8));
            dlt.headers().add("x-error", String.valueOf(causa.getMessage()).getBytes(StandardCharsets.UTF_8));
            dltTemplate.send(dlt).whenComplete((r, e) -> {
                if (e != null) {
                    log.error("No se pudo escribir en la DLT: origen={} particion={} offset={} error={}",
                            record.topic(), record.partition(), record.offset(), e.getMessage());
                }
            });
        };

        DefaultErrorHandler handler = new DefaultErrorHandler(recoverer, new FixedBackOff(2000L, 3L));
        // Payload inválido: reintentar no sirve, va directo a la DLT
        handler.addNotRetryableExceptions(IllegalArgumentException.class);
        return handler;
    }
}