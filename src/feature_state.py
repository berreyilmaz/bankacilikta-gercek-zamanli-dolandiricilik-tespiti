"""
Gerçek zamanlı özellik mühendisliği için
kullanıcı geçmişi yönetimi.

Özellikler yalnızca mevcut işlemden daha eski
işlemler kullanılarak hesaplanır.
"""

import math
from collections import deque


def normalize_text(value):
    if value is None:
        return None

    value = str(value).strip().lower()

    if value in ("", "nan", "null"):
        return None

    return value


class UserFeatureState:

    def __init__(self):

        # İşlem tutarı geçmişi
        self.amount_count = 0
        self.amount_mean = 0.0
        self.amount_m2 = 0.0

        # İşlem sıklığı geçmişi
        self.transactions_1h = deque()
        self.transactions_24h = deque()
        self.last_txn_time = None

        # Davranışsal geçmiş
        self.seen_emails = set()
        self.seen_devices = set()

        self.hour_counts = [0] * 24
        self.history_count = 0

    def calculate_features(self, timestamp, amount, email, device):

        email = normalize_text(email)
        device = normalize_text(device)

        hour = (timestamp // 3600) % 24

        # Geçersiz işlem sırasını önle
        if (
            self.last_txn_time is not None
            and timestamp <= self.last_txn_time
        ):
            raise ValueError("İşlem zaman sırası geçersiz.")

        # Zaman pencerelerinin güncellenmesi
        while (
            self.transactions_1h
            and self.transactions_1h[0] < timestamp - 3600
        ):
            self.transactions_1h.popleft()

        while (
            self.transactions_24h
            and self.transactions_24h[0] < timestamp - 86400
        ):
            self.transactions_24h.popleft()

        # Tutar özellikleri
        std = (
            math.sqrt(max(0.0, self.amount_m2 / self.amount_count))
            if self.amount_count > 0
            else 0.0
        )

        amount_ready = int(self.amount_count >= 2 and std > 0)

        zscore = (
            (amount - self.amount_mean) / std
            if amount_ready
            else 0.0
        )

        # Davranışsal geçmiş kontrolleri
        email_ready = int(
            email is not None and bool(self.seen_emails)
        )

        device_ready = int(
            device is not None and bool(self.seen_devices)
        )

        hour_ready = int(self.history_count >= 5)

        has_previous = int(self.last_txn_time is not None)

        return {
            "log_amount": math.log10(1 + amount),
            "amount_zscore": zscore,
            "amount_history_ready": amount_ready,

            "txn_count_1h": len(self.transactions_1h),
            "txn_count_24h": len(self.transactions_24h),

            "time_since_last_txn": (
                timestamp - self.last_txn_time
                if has_previous
                else -1
            ),

            "has_previous_txn": has_previous,

            "is_new_email_domain": int(
                email_ready and email not in self.seen_emails
            ),

            "is_new_device": int(
                device_ready and device not in self.seen_devices
            ),

            "is_unusual_hour": int(
                hour_ready and self.hour_counts[hour] == 0
            ),

            "email_missing": int(email is None),
            "device_missing": int(device is None),

            "email_history_ready": email_ready,
            "device_history_ready": device_ready,
            "hour_history_ready": hour_ready
        }

    def _update_history(self, timestamp, amount, email, device):

        email = normalize_text(email)
        device = normalize_text(device)

        hour = (timestamp // 3600) % 24

        # Welford algoritmasıyla tutar geçmişi
        self.amount_count += 1

        delta = amount - self.amount_mean

        self.amount_mean += delta / self.amount_count

        delta2 = amount - self.amount_mean

        self.amount_m2 += delta * delta2

        # İşlem sıklığı geçmişini güncelle
        self.transactions_1h.append(timestamp)
        self.transactions_24h.append(timestamp)

        self.last_txn_time = timestamp

        # Davranışsal geçmişi güncelle
        if email is not None:
            self.seen_emails.add(email)

        if device is not None:
            self.seen_devices.add(device)

        self.hour_counts[hour] += 1
        self.history_count += 1

    def process_timestamp_group(self, timestamp, transactions):

        transactions = list(transactions)

        # Önce aynı saniyedeki tüm işlemlerin
        # özelliklerini mevcut geçmişten hesapla
        results = []

        for txn in transactions:

            calculated = self.calculate_features(
                timestamp,
                txn["TransactionAmt"],
                txn["P_emaildomain"],
                txn["DeviceInfo"]
            )

            results.append({
                "TransactionID": txn["TransactionID"],
                **calculated
            })

        # Hesaplamalar tamamlandıktan sonra
        # geçmiş bilgilerini güncelle
        for txn in transactions:

            self._update_history(
                timestamp,
                txn["TransactionAmt"],
                txn["P_emaildomain"],
                txn["DeviceInfo"]
            )

        return results

    def stream_features(self, txn):
        """Son saniyeyi sonraki zaman damgasına kadar beklet, skoru hemen üret."""
        dt = txn["TransactionDT"]
        pending = getattr(self, "_pending", None)
        if pending is None:
            self._pending = pending = []
        if pending and dt < pending[0][0]:
            raise ValueError("Kullanıcı işlemleri zaman sırasına uymuyor")
        if pending and dt > pending[0][0]:
            for previous in pending:
                self._update_history(*previous)
            pending.clear()
        current = (dt, txn["TransactionAmt"], txn["P_emaildomain"], txn["DeviceInfo"])
        result = self.calculate_features(*current)
        pending.append(current)
        return result
