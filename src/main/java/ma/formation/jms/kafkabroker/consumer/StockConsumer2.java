package ma.formation.jms.kafkabroker.consumer;

import ma.formation.jms.kafkabroker.model.Commande;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

@Component
public class StockConsumer2 {

    private static final Logger log = LoggerFactory.getLogger(StockConsumer2.class);

    @KafkaListener(id = "stock-2", topics = "${app.kafka.topic.commandes}", groupId = "stock-group")
    public void recevoir(Commande commande, @Header(KafkaHeaders.RECEIVED_PARTITION) int partition) {
        log.info("Stock 2 a traité la commande {} ({}, quantité {}), partition {}", commande.id(),
                commande.produit(), commande.quantite(), partition);
    }
}
