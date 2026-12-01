# Fabric Event Streams (FES) Contract

Fabric Event Streams (FES) is Zalando's Kubernetes-native platform for declarative event streaming. It connects sources like PostgreSQL logical replication, DynamoDB Streams, and [Nakadi](https://nakadi.io/) to sinks like Nakadi, SQS, Kafka, and S3, with optional in-process transformations and recovery strategies. For the architecture and the lessons from running it, read [Declarative Event Streaming on Kubernetes at a Billion Events a Day](https://engineering.zalando.com/posts/2026/12/fabric-event-streams.html).

This repository contains the contract only. The operator and connector runtimes are not open source.

| File | Content |
|---|---|
| [`streams-schema.yaml`](streams-schema.yaml) | The strongly-typed contract. An OpenAPI 3.1 schema for sources, flows, sinks, and recovery strategies. |
| [`fabric-event-stream-crd.yaml`](fabric-event-stream-crd.yaml) | The `FabricEventStream` CustomResourceDefinition (`fabriceventstreams.zalando.org/v1`). Kubernetes validation cannot express polymorphic `oneOf` types, so the CRD is the structural subset of the schema. Keep the two in sync. |

## Example

```yaml
apiVersion: zalando.org/v1
kind: FabricEventStream
spec:
  applicationId: order-service
  eventStreams:
    - source:
        type: PostgresLogicalReplication
        jdbcConnection:
          # connection url, driver plugin, and secret keys omitted for brevity
          slotName: fes_orders
          publicationName: outbox
          databaseAuthentication:
            type: DatabaseAuthenticationSecret
            name: order-db.credentials
      sink:
        type: Nakadi
        eventType: order.order-created
```

## Using the Contract

1. Register the custom resource with `kubectl apply -f fabric-event-stream-crd.yaml`.
2. Generate domain models from `streams-schema.yaml` at build time in both your operator and your connector, for example with [Fabrikt](https://github.com/fabrikt-io/fabrikt) ([try it online](https://try.fabrikt.io)).
3. In the operator, for example one built on the [Java Operator SDK](https://github.com/operator-framework/java-operator-sdk), serialise each stream definition into a single `ConfigMap` data field as a nested `streams.yaml` block, and create the connector `Deployment`.
4. In the connector, mount the `ConfigMap` and parse `streams.yaml` with the same generated models.

## Advanced Pattern: In-Process SQL and Dynamic Routing

This example demonstrates in-process payload transformation and multi-destination fan-out using DuckDB SQL. A single incoming order event is transformed and dispatched in parallel across three distinct sink technologies: computing feature vectors for two [Hopsworks](https://www.hopsworks.ai/) feature groups, archiving raw records to S3, and conditionally routing high-value transactions to a [Nakadi](https://nakadi.io/) alert topic:

```yaml
apiVersion: zalando.org/v1
kind: FabricEventStream
metadata:
  name: order-to-features-archive-notify
  namespace: order-platform
spec:
  applicationId: order-service
  serviceAccountName: order-service-sa  # Pod identity for AWS IAM permissions (S3)
  eventStreams:
    - uniqueStreamId: orders-fanout
      source:
        type: NakadiStreamsSubscription
        nakadiSubscription:
          eventTypeName: order.transaction
          consumerGroup: order-transaction-features-pipeline
          adminTeams:
            - order-team
      flow:
        type: SqlConversion
        sqlEngine: duckdb
        sqlStatement: |
          WITH order_data AS (
            SELECT
              event ->> '$.data.order_id' AS order_id,
              event ->> '$.data.customer_id' AS customer_id,
              CAST(event ->> '$.data.total_price_cents' AS INTEGER) AS total_price_cents,
              event ->> '$.data.region' AS region,
              event ->> '$.data.payment_method' AS payment_method,
              event ->> '$.data.delivery_address.country' AS country,
              event ->> '$.data.delivery_address.postal_code' AS postal_code,
              json_array_length(event -> '$.data.items') AS item_count,
              json_extract_array(event, '$.data.items[*].category') AS item_categories,
              event ->> '$.metadata.occurred_at' AS occurred_at
            FROM source_event
          )
          -- Route 1: Customer purchase behavior features for recommendation models
          SELECT
            'hopsworks-customer-behavior' AS sink,
            json_object(
              'customer_id', customer_id,
              'order_value_eur', CAST(total_price_cents AS FLOAT) / 100.0,
              'item_count', item_count,
              'avg_item_price_eur', CAST(total_price_cents AS FLOAT) / 100.0 / item_count,
              'categories_purchased', array_to_string(item_categories, ','),
              'payment_method_encoded', CASE WHEN payment_method = 'credit_card' THEN 1 ELSE 0 END,
              'timestamp', occurred_at
            ) AS event
          FROM order_data

          UNION ALL

          -- Route 2: Geographic and regional features for location-based models
          SELECT
            'hopsworks-geographic-features' AS sink,
            json_object(
              'customer_id', customer_id,
              'geography_region', region || '_' || country,
              'country', country,
              'postal_code_prefix', SUBSTR(postal_code, 1, 2),
              'order_value_eur', CAST(total_price_cents AS FLOAT) / 100.0,
              'timestamp', occurred_at
            ) AS event
          FROM order_data

          UNION ALL

          -- Route 3: Archive everything to S3 (unconditional fan-out)
          SELECT
            's3-order-archive' AS sink,
            json_object(
              'order_id', order_id,
              'customer_id', customer_id,
              'total_price_cents', total_price_cents,
              'region', region,
              'country', country,
              'item_count', item_count,
              'occurred_at', occurred_at
            ) AS event
          FROM order_data

          UNION ALL

          -- Route 4: High-value order alerts (conditional routing)
          SELECT
            'nakadi-order-alerts' AS sink,
            json_object(
              'order_id', order_id,
              'customer_id', customer_id,
              'order_value_eur', CAST(total_price_cents AS FLOAT) / 100.0,
              'alert_reason', 'high_value_order'
            ) AS event
          FROM order_data
          WHERE total_price_cents > 50000

      sink:
        type: Dynamic
        sinks:
          hopsworks-customer-behavior:
            type: Hopsworks
            hopsworksProjectName: recommendation-engine
            hopsworksConnectionDetails:
              hostUrl: feature-store.example.com
              hostPort: 443
            hopsworksFeatureGroup:
              name: customer_purchase_behavior
              version: 1
            hopsworksAuthentication:
              type: HopsworksApiKeySecret
              name: hopsworks-credentials
              apiKeyKey: api-key

          hopsworks-geographic-features:
            type: Hopsworks
            hopsworksProjectName: recommendation-engine
            hopsworksConnectionDetails:
              hostUrl: feature-store.example.com
              hostPort: 443
            hopsworksFeatureGroup:
              name: geographic_customer_features
              version: 1
            hopsworksAuthentication:
              type: HopsworksApiKeySecret
              name: hopsworks-credentials
              apiKeyKey: api-key

          s3-order-archive:
            type: S3
            bucket: order-archive-example
            key:
              type: GeneratedUuid
              keyPrefix: "orders/transactions/"

          nakadi-order-alerts:
            type: Nakadi
            eventType: order.high-value-alert
            maxBatchSize: 50
            partitionKeyFields: [ "order_id", "customer_id" ]
```

## Status

These files are a reference snapshot, released as version 1.0.0. They are not kept in sync with the version that runs at Zalando.

## License

MIT. See [LICENSE](LICENSE).
