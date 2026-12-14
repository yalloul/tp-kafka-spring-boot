package ma.formation.jms.kafkabroker.consumer;

import ma.formation.jms.kafkabroker.model.Commande;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

@Component
public class MailConsumer {

    private static final Logger log = LoggerFactory.getLogger(MailConsumer.class);

    @KafkaListener(id = "mail", topics = "${app.kafka.topic.commandes}", groupId = "mail-group")
    public void recevoir(Commande commande, @Header(KafkaHeaders.RECEIVED_PARTITION) int partition) {
        log.info("Mail simulé pour la commande {} ({}), partition {}", commande.id(),
                commande.produit(), partition);
    }
}
