"""
Alarm tuketicisi - fraud-alerts topic'ini dinler.

Her alarmi konsola okunakli bir satir olarak yazar ve
logs/alerts.log dosyasina JSON satiri olarak kaydeder.

Kullanim (proje klasorunde, venv acik):
    python src/alert_consumer.py                  # sadece yeni alarmlar
    python src/alert_consumer.py --from-beginning # topic'teki tum alarmlar
"""
import argparse
import json
import os
from datetime import datetime, timezone

from confluent_kafka import Consumer


def format_alert(n, a):
    gercek = "GERCEK FRAUD" if a.get("is_fraud") == 1 else "normal"
    kurallar = ", ".join(a.get("triggered_rules") or []) or "-"
    model = a.get("fraud_score")
    model_txt = f"{model:.3f}" if model is not None else "-"
    return (f"[ALARM #{n}] islem={a['transaction_id']} | kullanici={a['user_id']} | "
            f"tutar={a['amount']:.2f} | model={model_txt} | risk={a['risk_score']:.1f} | "
            f"kurallar: {kurallar} | etiket: {gercek}")


def main():
    ap = argparse.ArgumentParser(description="fraud-alerts tuketicisi")
    ap.add_argument("--bootstrap", default="localhost:9092")
    ap.add_argument("--topic", default="fraud-alerts")
    ap.add_argument("--group", default="alert-consumer")
    ap.add_argument("--log", default="logs/alerts.log")
    ap.add_argument("--from-beginning", action="store_true")
    args = ap.parse_args()

    os.makedirs(os.path.dirname(args.log), exist_ok=True)

    group = args.group
    if args.from_beginning:
        # Yeni bir grup adi -> topic'in en basindan okur
        group = f"{args.group}-{int(datetime.now().timestamp())}"

    consumer = Consumer({
        "bootstrap.servers": args.bootstrap,
        "group.id": group,
        "auto.offset.reset": "earliest" if args.from_beginning else "latest",
        "enable.auto.commit": True,
    })
    consumer.subscribe([args.topic])
    print(f"'{args.topic}' dinleniyor... (Ctrl+C ile durdur)")

    toplam, dogru = 0, 0
    try:
        with open(args.log, "a", encoding="utf-8") as log:
            while True:
                msg = consumer.poll(1.0)
                if msg is None:
                    continue
                if msg.error():
                    print("Kafka hatasi:", msg.error())
                    continue

                alarm = json.loads(msg.value().decode("utf-8"))
                toplam += 1
                dogru += 1 if alarm.get("is_fraud") == 1 else 0

                print(format_alert(toplam, alarm))

                alarm["received_at"] = datetime.now(timezone.utc).isoformat()
                log.write(json.dumps(alarm, ensure_ascii=False) + "\n")
                log.flush()
    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()
        print(f"\nDurduruldu. Toplam alarm: {toplam} | gercek fraud: {dogru}")


if __name__ == "__main__":
    main()
