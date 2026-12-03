# Mock loyalty platform: a small custom Python data source that POSTs rows as JSON.
# The default endpoint is httpbin.org, a public echo service; it ignores the Idempotency-Key header.
import json
import urllib.request

from pyspark.sql.datasource import DataSource, DataSourceWriter, WriterCommitMessage

ENDPOINT = spark.conf.get("demo.loyalty_endpoint")


class LoyaltyApiWriter(DataSourceWriter):
    def __init__(self, options):
        self.key = options["idempotency_key"]

    def write(self, rows):
        body = json.dumps([r.asDict() for r in rows], default=str).encode()
        req = urllib.request.Request(ENDPOINT, data=body, method="POST", headers={
            "Content-Type": "application/json", "Idempotency-Key": self.key})
        urllib.request.urlopen(req, timeout=30)  # raises on HTTP errors
        return WriterCommitMessage()


class LoyaltyApi(DataSource):
    @classmethod
    def name(cls):
        return "loyalty_api"

    def writer(self, schema, overwrite):
        return LoyaltyApiWriter(self.options)


spark.dataSource.register(LoyaltyApi)
