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
from stream_contract import CAT, NUM, CUTOFF

# Asama 4'teki validation/test zaman siniri
TEST_START_DT = CUTOFF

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
    if pd.isna(value):
        return None
    return value


def load_transactions(data_dir, start_dt, limit, version="v1", history=False):
    cols = TXN_COLS + (NUM + CAT if version == "v3" else [])
    chunks = pd.read_csv(f"{data_dir}/train_transaction.csv", usecols=cols,
                         chunksize=25000, keep_default_na=False, na_values=[""],
                         dtype={c: str for c in cols if c in CAT + ["ProductCD", "P_emaildomain"]})
    with chunks:
        txn = pd.concat((part.loc[(part["TransactionDT"] <= start_dt) if history
                                  else (part["TransactionDT"] > start_dt)].copy()
                         for part in chunks), ignore_index=True)
    idt = pd.read_csv(f"{data_dir}/train_identity.csv", usecols=ID_COLS,
                      keep_default_na=False, na_values=[""], dtype={"DeviceInfo": str})
    df = txn.merge(idt, on="TransactionID", how="left", validate="one_to_one")
    df = df.sort_values(["TransactionDT", "TransactionID"])
    if limit:
        df = df.head(limit)
    return df


def to_message(row, version="v1"):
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
    if version == "v3":
        for key in NUM:
            value = getattr(row, key)
            msg[key] = float(value) if pd.notna(value) and math.isfinite(float(value)) else None
        for key in CAT:
            value = getattr(row, key)
            msg[key] = str(value) if pd.notna(value) else None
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
    ap.add_argument("--topic")
    ap.add_argument("--version", choices=["v1", "v3"], default="v1")
    ap.add_argument("--data-dir", default="data/raw/ieee")
    ap.add_argument("--start-dt", type=int, default=TEST_START_DT)
    ap.add_argument("--dry-run", action="store_true", help="gondermeden sadece kontrol et")
    args = ap.parse_args()

    args.topic = args.topic or ("transactions-v3" if args.version == "v3" else "transactions")
    print("Veri yukleniyor...", args.version, args.topic)
    df = load_transactions(args.data_dir, args.start_dt, args.limit, args.version)
    if df.empty:
        ap.error("İşlem bulunamadı")
    print(f"Gonderilecek islem sayisi: {len(df):,}")
    print(f"Fraud orani: %{df['isFraud'].mean() * 100:.2f}")
    print(f"Farkli kullanici: {df.apply(lambda r: make_user_id(r.card1, r.addr1, r.TransactionID), axis=1).nunique():,}")

    if args.dry_run:
        _, ornek = to_message(next(df.itertuples(index=False)), args.version)
        print("Ornek mesaj:")
        print(json.dumps(ornek, allow_nan=False, indent=2, ensure_ascii=False))
        return

    from confluent_kafka import Producer
    producer = Producer({"bootstrap.servers": args.bootstrap, "acks": "all", "linger.ms": 5})
    interval = 1.0 / args.rate
    start = time.time()

    try:
        for i, row in enumerate(df.itertuples(index=False)):
            key, msg = to_message(row, args.version)
            producer.produce(args.topic, key=key, value=json.dumps(msg, allow_nan=False), on_delivery=on_delivery)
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
