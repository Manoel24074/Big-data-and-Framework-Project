import json
from confluent_kafka import Consumer, KafkaError
from config import KAFKA_CONFIG


def run_alerts_consumer():
    conf = {
        **KAFKA_CONFIG,
        'group.id': 'alerts-notifier',
        'auto.offset.reset': 'latest',
        'enable.auto.commit': False,  # Commit manuel requis par le sujet
        'partition.assignment.strategy': 'cooperative-sticky'  # Stratégie exigée
    }

    consumer = Consumer(conf)
    topic = 'alerts'  # Consomme depuis le topic des alertes

    # Optionnel : Afficher l'assignation des partitions pour les tests (requis par le sujet)
    def print_assignment(consumer, partitions):
        print(f"[REBALANCE] Nouvelles partitions assignées : {[p.partition for p in partitions]}")

    consumer.subscribe([topic], on_assign=print_assignment,
                       on_revoke=lambda c, p: print("[REBALANCE] Partitions révoquées"))
    print(f"Alerts Notifier démarré. En écoute sur le topic '{topic}'...")

    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                else:
                    print(f"Erreur Kafka : {msg.error()}")
                    break

            # Traitement de l'alerte
            alert_data = json.loads(msg.value().decode('utf-8'))
            vehicle_id = alert_data.get('vehicle_id', 'UNKNOWN')
            alerts = alert_data.get('alerts', [])

            print(f"[ALERTE REÇUE] Véhicule {vehicle_id} -> {alerts}")

            # Commit manuel de l'offset après traitement réussi (requis)
            consumer.commit(msg, asynchronous=False)

    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()


if __name__ == "__main__":
    run_alerts_consumer()