# Databricks notebook source
# MAGIC %md
# MAGIC # Create / delete topics on the ingestion test MSK cluster (IAM auth)
# MAGIC
# MAGIC Brokers are MSK public IAM endpoints (port 9198), reachable from serverless.
# MAGIC Authentication uses the Unity Catalog service credential that RTM pipelines pass as
# MAGIC `databricks.serviceCredential`. The admin client can't use that option, so this
# MAGIC notebook signs MSK IAM tokens with the credential's temporary AWS credentials.

# COMMAND ----------

# MAGIC %pip install confluent-kafka aws-msk-iam-sasl-signer-python

# COMMAND ----------

import os
import socket

import boto3
from aws_msk_iam_sasl_signer import MSKAuthTokenProvider
from confluent_kafka.admin import AdminClient, NewTopic

# COMMAND ----------

REGION = "us-west-2"
SERVICE_CREDENTIAL = "<KAFKA_SERVICE_CREDENTIAL>"

kafka_bootstrap_servers = "<KAFKA_BOOTSTRAP_SERVERS>"

# Shared cluster: prefix our topics so the delete cell can't touch anyone else's.
TOPIC_PREFIX = "blog_asr_"
transactions_topic = f"{TOPIC_PREFIX}transactions"
output_topics = [f"{TOPIC_PREFIX}transactions_enriched_{i}" for i in (1, 2, 3)]
all_topics = [transactions_topic] + output_topics
num_partitions = 8

# Shared brokers: a full replay is ~54M records per topic, so don't keep data forever.
retention_ms = 2 * 24 * 60 * 60 * 1000  # 2 days

# COMMAND ----------

# Every broker must be reachable: clients talk to whichever broker leads a partition.
for broker in kafka_bootstrap_servers.split(','):
    host, port = broker.split(':')
    try:
        ip = socket.gethostbyname(host)
        socket.create_connection((host, int(port)), timeout=5).close()
        print(f"OK    {host} ({ip})")
    except Exception as e:
        print(f"FAIL  {host}: {e}")

# COMMAND ----------

def oauth_cb(oauth_config):
    # Fresh temporary AWS credentials from the UC service credential on every token refresh
    session = boto3.Session(
        botocore_session=dbutils.credentials.getServiceCredentialsProvider(SERVICE_CREDENTIAL),
        region_name=REGION,
    )
    creds = session.get_credentials().get_frozen_credentials()
    os.environ["AWS_ACCESS_KEY_ID"] = creds.access_key
    os.environ["AWS_SECRET_ACCESS_KEY"] = creds.secret_key
    os.environ["AWS_SESSION_TOKEN"] = creds.token

    token, expiry_ms = MSKAuthTokenProvider.generate_auth_token(REGION)
    return token, expiry_ms / 1000  # confluent-kafka expects seconds


def admin_client():
    admin = AdminClient({
        "bootstrap.servers": kafka_bootstrap_servers,
        "security.protocol": "SASL_SSL",
        "sasl.mechanisms": "OAUTHBEARER",
        "oauth_cb": oauth_cb,
    })
    admin.poll(1)  # triggers oauth_cb so the first request is authenticated
    return admin

# COMMAND ----------

# Auth check: list the cluster's topics and show which of ours already exist.
existing = set(admin_client().list_topics(timeout=30).topics)

print(f"Cluster has {len(existing)} topics")
for topic_name in all_topics:
    print(f"{'exists ' if topic_name in existing else 'missing'}  {topic_name}")

# COMMAND ----------

admin = admin_client()
for topic_name, future in admin.delete_topics(all_topics, operation_timeout=30).items():
    try:
        future.result()
        print(f"Topic '{topic_name}' marked for deletion.")
    except Exception as e:
        print(f"Failed to delete topic '{topic_name}': {e}")

# COMMAND ----------

# Topic deletion is asynchronous. If a create fails with "marked for deletion", rerun this cell.
new_topics = [
    NewTopic(
        topic_name,
        num_partitions=num_partitions,
        replication_factor=3,
        config={"retention.ms": str(retention_ms)},
    )
    for topic_name in all_topics
]

admin = admin_client()
for topic_name, future in admin.create_topics(new_topics, operation_timeout=30).items():
    try:
        future.result()
        print(f"Topic '{topic_name}' created successfully.")
    except Exception as e:
        print(f"Error creating topic '{topic_name}': {e}")

# COMMAND ----------
