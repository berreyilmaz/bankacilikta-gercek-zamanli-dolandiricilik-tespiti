-- Gercek zamanli dolandiricilik tespiti - Cassandra semasi
-- Calistirma: docker exec -i cassandra cqlsh < infra/cassandra/schema.cql

CREATE KEYSPACE IF NOT EXISTS fraud
  WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};

USE fraud;

-- Sorgu: "Bu kullanicinin son N islemi"
CREATE TABLE IF NOT EXISTS transactions_by_user (
    user_id              text,
    transaction_dt       bigint,
    transaction_id       bigint,
    produced_at          timestamp,
    scored_at            timestamp,
    amount               double,
    product_cd           text,
    card1                int,
    addr1                int,
    p_emaildomain        text,
    device_info          text,
    amount_zscore        double,
    txn_count_1h         int,
    txn_count_24h        int,
    time_since_last_txn  double,
    is_new_device        int,
    is_new_email_domain  int,
    is_unusual_hour      int,
    fraud_score          double,
    risk_score           double,
    risk_level           text,
    is_alert             boolean,
    is_fraud             int,
    latency_ms           bigint,
    PRIMARY KEY ((user_id), transaction_dt, transaction_id)
) WITH CLUSTERING ORDER BY (transaction_dt DESC, transaction_id DESC);

-- Sorgu: "Bugunun alarmlari, en yenisi once"
CREATE TABLE IF NOT EXISTS fraud_alerts_by_day (
    alert_date      date,
    scored_at       timestamp,
    transaction_id  bigint,
    user_id         text,
    amount          double,
    fraud_score     double,
    risk_score      double,
    risk_level      text,
    is_fraud        int,
    PRIMARY KEY ((alert_date), scored_at, transaction_id)
) WITH CLUSTERING ORDER BY (scored_at DESC, transaction_id DESC);
