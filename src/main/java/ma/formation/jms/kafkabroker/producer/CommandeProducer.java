package ma.formation.jms.kafkabroker.producer;

import java.util.concurrent.CompletableFuture;

import ma.formation.jms.kafkabroker.model.Commande;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

@Service
public class CommandeProducer {

    private static final Logger log = LoggerFactory.getLogger(CommandeProducer.class);

    private final KafkaTemplate<String, Commande> kafkaTemplate;
    private final String topic;

    public CommandeProducer(KafkaTemplate<String, Commande> kafkaTemplate,
                            @Value("${app.kafka.topic.commandes}") String topic) {
        this.kafkaTemplate = kafkaTemplate;
        this.topic = topic;
    }

    public CompletableFuture<SendResult<String, Commande>> envoyerCommande(Commande commande) {
        return kafkaTemplate.send(topic, commande.id(), commande).thenApply(result -> {
            var metadata = result.getRecordMetadata();
            log.info("Commande {} publiée, partition {}, offset {}", commande.id(),
                    metadata.partition(), metadata.offset());
            return result;
        });
    }
}
