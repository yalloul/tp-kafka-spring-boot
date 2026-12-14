package ma.formation.jms.kafkabroker.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration(proxyBeanMethods = false)
public class KafkaTopicConfig {

    @Bean
    NewTopic commandesTopic(@Value("${app.kafka.topic.commandes}") String topic) {
        return TopicBuilder.name(topic).partitions(3).replicas(1).build();
    }
}
