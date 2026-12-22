import os
import json
from pathlib import Path
from urllib.parse import quote_plus

username = quote_plus(os.environ["MONGO_USER"])
password = quote_plus(os.environ["MONGO_PASSWORD"])

mongo_uri = (
    f"mongodb://{username}:{password}"
    "@mongodb:27017/?authSource=admin"
)

base_dir = Path(__file__).resolve().parent


def create_config(name, topic, collection, key):

    config = {
        "name": name,
        "config": {
            "connector.class":
                "com.mongodb.kafka.connect.MongoSinkConnector",

            "tasks.max": "1",

            "topics": topic,

            "connection.uri": mongo_uri,

            "database": "pharma_db",

            "collection": collection,

            "key.converter":
                "org.apache.kafka.connect.storage.StringConverter",

            "value.converter":
                "org.apache.kafka.connect.json.JsonConverter",

            "value.converter.schemas.enable": "false",

            "document.id.strategy":
                "com.mongodb.kafka.connect.sink.processor.id.strategy.PartialValueStrategy",

            "document.id.strategy.partial.value.projection.type":
                "AllowList",

            "document.id.strategy.partial.value.projection.list":
                key,

            "writemodel.strategy":
                "com.mongodb.kafka.connect.sink.writemodel.strategy.ReplaceOneBusinessKeyStrategy",

            "max.batch.size": "100",

            "errors.tolerance": "none",

            "consumer.override.auto.offset.reset": "earliest"
        }
    }

    path = base_dir / f"{name}.json"

    with open(path, "w") as file:
        json.dump(config, file, indent=4)

    path.chmod(0o600)

    print(f"Created: {path.name}")


create_config(
    "pharma-events-mongodb-sink",
    "pharma-events-processed",
    "business_events",
    "event_id"
)

create_config(
    "pharma-alerts-mongodb-sink",
    "pharma-business-alerts",
    "transaction_alerts",
    "alert_id"
)
