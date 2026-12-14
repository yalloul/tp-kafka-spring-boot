package ma.formation.jms.kafkabroker.controller;

import java.util.concurrent.CompletableFuture;

import ma.formation.jms.kafkabroker.model.Commande;
import ma.formation.jms.kafkabroker.producer.CommandeProducer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/commandes")
public class CommandeController {

    private static final Logger log = LoggerFactory.getLogger(CommandeController.class);

    private final CommandeProducer producer;

    public CommandeController(CommandeProducer producer) {
        this.producer = producer;
    }

    @PostMapping
    public CompletableFuture<ResponseEntity<String>> creerCommande(@RequestBody Commande commande) {
        if (commande.id() == null || commande.id().isBlank()
                || commande.produit() == null || commande.produit().isBlank()
                || commande.quantite() == null || commande.quantite() <= 0) {
            return CompletableFuture.completedFuture(ResponseEntity.badRequest()
                    .body("Les champs id, produit et une quantité strictement positive sont requis."));
        }

        return producer.envoyerCommande(commande)
                .thenApply(resultat -> ResponseEntity.accepted().body("Commande publiée : " + commande.id()));
    }

    @ExceptionHandler({org.springframework.kafka.KafkaException.class, org.apache.kafka.common.KafkaException.class})
    public ResponseEntity<String> echecPublication(RuntimeException erreur) {
        log.warn("Publication Kafka impossible", erreur);
        return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE).body("Publication Kafka indisponible.");
    }
}
