"""
Kafka producer - islem simulatoru

IEEE-CIS test donemindeki islemleri zaman sirasina gore
JSON olarak 'transactions' topic'ine gonderir.

Kullanim:
    python src/producer.py --dry-run           # gondermeden kontrol
    python src/producer.py --limit 10 --rate 5 # 10 islem, saniyede 5
    python src/producer.py --rate 50           # tum test donemi
"""
import argparse
import json
import math
import time

import pandas as pd
from confluent_kafka import Producer

# Asama 4'teki validation/test zaman siniri
TEST_START_DT = 13145590

TXN_COLS = ["TransactionID", "isFraud", "TransactionDT", "TransactionAmt",
            "ProductCD", "card1", "addr1", "P_emaildomain"]
ID_COLS = ["TransactionID", "DeviceInfo"]

stats = {"ok": 0, "err": 0}


def make_user_id(card1, addr1, txn_id):
    """src/features.py -> add_user_key ile ayni mantik."""
    if pd.notna(card1) and pd.notna(addr1):
        return f"card:{int(card1)}|addr:{int(addr1)}"
    return f"txn:{int(txn_id)}"


def clean(value):
    """NaN degerlerini JSON null'a cevirir."""
    if value is None:
        return None
    if isinstance(value, float) and math.isnan(value):
        return None
    return value


def load_transactions(data_dir, start_dt, limit):
    txn = pd.read_csv(f"{data_dir}/train_transaction.csv", usecols=TXN_COLS)
    idt = pd.read_csv(f"{data_dir}/train_identity.csv", usecols=ID_COLS)
    df = txn.merge(idt, on="TransactionID", how="left")
    df = df[df["TransactionDT"] > start_dt]
    df = df.sort_values(["TransactionDT", "TransactionID"])
    if limit:
        df = df.head(limit)
    return df


def to_message(row):
    user_id = make_user_id(row.card1, row.addr1, row.TransactionID)
    msg = {
        "TransactionID": int(row.TransactionID),
        "TransactionDT": int(row.TransactionDT),
        "TransactionAmt": float(row.TransactionAmt),
        "ProductCD": clean(row.ProductCD),
        "card1": int(row.card1) if pd.notna(row.card1) else None,
        "addr1": int(row.addr1) if pd.notna(row.addr1) else None,
        "P_emaildomain": clean(row.P_emaildomain),
        "DeviceInfo": clean(row.DeviceInfo),
        "user_id": user_id,
        "isFraud": int(row.isFraud),
        "produced_at": int(time.time() * 1000),
    }
    return user_id, msg


def on_delivery(err, msg):
    if err is not None:
        stats["err"] += 1
        print("HATA:", err)
    else:
        stats["ok"] += 1


def main():
    ap = argparse.ArgumentParser(description="IEEE-CIS islem simulatoru")
    ap.add_argument("--rate", type=float, default=50, help="saniyedeki islem sayisi")
    ap.add_argument("--limit", type=int, default=0, help="gonderilecek islem sayisi (0 = hepsi)")
    ap.add_argument("--bootstrap", default="localhost:9092")
    ap.add_argument("--topic", default="transactions")
    ap.add_argument("--data-dir", default="data/raw/ieee")
    ap.add_argument("--start-dt", type=int, default=TEST_START_DT)
    ap.add_argument("--dry-run", action="store_true", help="gondermeden sadece kontrol et")
    args = ap.parse_args()

    print("Veri yukleniyor...")
    df = load_transactions(args.data_dir, args.start_dt, args.limit)
    print(f"Gonderilecek islem sayisi: {len(df):,}")
    print(f"Fraud orani: %{df['isFraud'].mean() * 100:.2f}")
    print(f"Farkli kullanici: {df.apply(lambda r: make_user_id(r.card1, r.addr1, r.TransactionID), axis=1).nunique():,}")

    if args.dry_run:
        _, ornek = to_message(next(df.itertuples(index=False)))
        print("Ornek mesaj:")
        print(json.dumps(ornek, indent=2, ensure_ascii=False))
        return

    producer = Producer({"bootstrap.servers": args.bootstrap, "acks": "all", "linger.ms": 5})
    interval = 1.0 / args.rate
    start = time.time()

    try:
        for i, row in enumerate(df.itertuples(index=False)):
            key, msg = to_message(row)
            producer.produce(args.topic, key=key, value=json.dumps(msg), on_delivery=on_delivery)
            producer.poll(0)

            if (i + 1) % 1000 == 0:
                elapsed = time.time() - start
                print(f"{i + 1:,} islem gonderildi | gercek hiz: {(i + 1) / elapsed:.1f} islem/sn")

            # Hiz kontrolu: bir sonraki islemin zamani gelene kadar bekle
            wait = start + (i + 1) * interval - time.time()
            if wait > 0:
                time.sleep(wait)
    except KeyboardInterrupt:
        print("\nDurduruldu (Ctrl+C)")
    finally:
        producer.flush(10)
        elapsed = time.time() - start
        print(f"Bitti: {stats['ok']:,} basarili, {stats['err']:,} hatali, sure {elapsed:.1f} sn")


if __name__ == "__main__":
    main()
