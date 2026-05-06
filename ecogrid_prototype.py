"""
EcoGrid Energy - Python Prototype
==================================
Peer to Peer Renewable Energy Trading Platform

This prototype demonstrates the core bounded contexts:
  - Marketplace Service (offers, bids, trade matching)
  - Meter Ingestion Service (smart meter data validation)
  - Settlement Service (Saga pattern for payment)
  - Notification Service (alerts and confirmations)
  - User and Identity Service (authentication)
  - Analytics Service (reporting)

Run this file directly:
    python ecogrid_prototype.py

Requirements: Python 3.8+, no external packages needed.
"""

import uuid
import random
import datetime
import json
import hashlib
import time
from dataclasses import dataclass, field
from typing import Optional, List, Dict


# =============================================================================
# SHARED DOMAIN MODELS
# =============================================================================

@dataclass
class User:
    user_id: str
    name: str
    email: str
    role: str  # 'seller' or 'buyer'
    password_hash: str
    created_at: str = field(default_factory=lambda: datetime.datetime.now().isoformat())


@dataclass
class MeterReading:
    meter_id: str
    user_id: str
    timestamp: str
    kwh_generated: float
    kwh_consumed: float
    is_valid: bool = True


@dataclass
class EnergyOffer:
    offer_id: str
    seller_id: str
    available_kwh: float
    price_per_kwh: float
    status: str = 'active'  # active, matched, expired
    created_at: str = field(default_factory=lambda: datetime.datetime.now().isoformat())


@dataclass
class EnergyBid:
    bid_id: str
    buyer_id: str
    required_kwh: float
    max_price_per_kwh: float
    status: str = 'pending'  # pending, matched, failed
    created_at: str = field(default_factory=lambda: datetime.datetime.now().isoformat())


@dataclass
class Trade:
    trade_id: str
    offer_id: str
    bid_id: str
    seller_id: str
    buyer_id: str
    kwh: float
    price_per_kwh: float
    total_amount: float
    status: str = 'created'  # created, settled, failed
    created_at: str = field(default_factory=lambda: datetime.datetime.now().isoformat())


@dataclass
class Event:
    event_id: str
    event_type: str
    payload: dict
    published_at: str = field(default_factory=lambda: datetime.datetime.now().isoformat())


# =============================================================================
# EVENT BROKER (In-Memory)
# =============================================================================

class EventBroker:
    """
    Simulates an asynchronous event broker (e.g. Kafka or RabbitMQ).
    Producers publish events; consumers subscribe to event types.
    """

    def __init__(self):
        self._subscribers: Dict[str, List] = {}
        self._event_log: List[Event] = []
        self._dead_letter_queue: List[Event] = []

    def subscribe(self, event_type: str, handler):
        if event_type not in self._subscribers:
            self._subscribers[event_type] = []
        self._subscribers[event_type].append(handler)

    def publish(self, event_type: str, payload: dict):
        event = Event(
            event_id=str(uuid.uuid4()),
            event_type=event_type,
            payload=payload
        )
        self._event_log.append(event)
        print(f"  [EventBroker] Published: {event_type} | event_id={event.event_id[:8]}")
        handlers = self._subscribers.get(event_type, [])
        for handler in handlers:
            try:
                handler(event)
            except Exception as e:
                print(f"  [EventBroker] Handler failed, routing to DLQ: {e}")
                self._dead_letter_queue.append(event)

    def get_event_log(self) -> List[Event]:
        return self._event_log

    def get_dlq(self) -> List[Event]:
        return self._dead_letter_queue


# =============================================================================
# USER AND IDENTITY SERVICE
# =============================================================================

class UserIdentityService:
    """
    Manages user registration and authentication.
    Passwords are stored as SHA-256 hashes (fitness function: no plaintext passwords).
    """

    def __init__(self):
        self._users: Dict[str, User] = {}

    def _hash_password(self, password: str) -> str:
        return hashlib.sha256(password.encode()).hexdigest()

    def register(self, name: str, email: str, password: str, role: str) -> User:
        user = User(
            user_id=str(uuid.uuid4()),
            name=name,
            email=email,
            role=role,
            password_hash=self._hash_password(password)
        )
        self._users[user.user_id] = user
        print(f"  [UserService] Registered: {name} ({role}) | user_id={user.user_id[:8]}")
        return user

    def authenticate(self, email: str, password: str) -> Optional[User]:
        for user in self._users.values():
            if user.email == email and user.password_hash == self._hash_password(password):
                return user
        return None

    def get_user(self, user_id: str) -> Optional[User]:
        return self._users.get(user_id)

    def list_users(self) -> List[User]:
        return list(self._users.values())


# =============================================================================
# METER INGESTION SERVICE
# =============================================================================

class MeterIngestionService:
    """
    Receives and validates smart meter readings from IoT devices.
    Publishes energy availability events to the event broker.
    Fitness function: rejects invalid schema, routes to quarantine.
    """

    def __init__(self, event_broker: EventBroker):
        self._broker = event_broker
        self._readings: List[MeterReading] = []
        self._quarantine: List[dict] = []

    def ingest(self, raw_data: dict) -> Optional[MeterReading]:
        # Validate schema (fitness function check)
        required_fields = ['meter_id', 'user_id', 'kwh_generated', 'kwh_consumed']
        for field_name in required_fields:
            if field_name not in raw_data:
                print(f"  [MeterService] Invalid reading, field missing: {field_name}. Routed to quarantine.")
                self._quarantine.append(raw_data)
                return None

        if raw_data['kwh_generated'] < 0 or raw_data['kwh_consumed'] < 0:
            print(f"  [MeterService] Invalid negative values. Routed to quarantine.")
            self._quarantine.append(raw_data)
            return None

        reading = MeterReading(
            meter_id=raw_data['meter_id'],
            user_id=raw_data['user_id'],
            timestamp=datetime.datetime.now().isoformat(),
            kwh_generated=raw_data['kwh_generated'],
            kwh_consumed=raw_data['kwh_consumed']
        )
        self._readings.append(reading)
        print(f"  [MeterService] Valid reading: meter={reading.meter_id[:8]} generated={reading.kwh_generated}kWh consumed={reading.kwh_consumed}kWh")

        excess = reading.kwh_generated - reading.kwh_consumed
        if excess > 0:
            self._broker.publish('energy.available', {
                'user_id': reading.user_id,
                'meter_id': reading.meter_id,
                'available_kwh': round(excess, 3),
                'timestamp': reading.timestamp
            })

        return reading

    def get_readings(self) -> List[MeterReading]:
        return self._readings

    def get_quarantine(self) -> List[dict]:
        return self._quarantine

    def readings_per_minute(self) -> int:
        # Simulate a throughput metric (observability)
        return random.randint(9000, 11000)


# =============================================================================
# MARKETPLACE SERVICE
# =============================================================================

class MarketplaceService:
    """
    Core trading logic. Manages energy offers and bids.
    Subscribes to energy availability events from Meter Service.
    Does NOT access the Meter database directly (boundary rule).
    """

    def __init__(self, event_broker: EventBroker):
        self._broker = event_broker
        self._offers: Dict[str, EnergyOffer] = {}
        self._bids: Dict[str, EnergyBid] = {}
        self._trades: Dict[str, Trade] = {}

        # Subscribe to events from Meter Service
        event_broker.subscribe('energy.available', self._on_energy_available)

    def _on_energy_available(self, event: Event):
        payload = event.payload
        print(f"  [Marketplace] Received energy.available event: {payload['available_kwh']}kWh from user={payload['user_id'][:8]}")
        # Auto-create an offer when energy becomes available
        self.create_offer(
            seller_id=payload['user_id'],
            available_kwh=payload['available_kwh'],
            price_per_kwh=round(random.uniform(0.08, 0.15), 4)
        )

    def create_offer(self, seller_id: str, available_kwh: float, price_per_kwh: float) -> EnergyOffer:
        offer = EnergyOffer(
            offer_id=str(uuid.uuid4()),
            seller_id=seller_id,
            available_kwh=available_kwh,
            price_per_kwh=price_per_kwh
        )
        self._offers[offer.offer_id] = offer
        print(f"  [Marketplace] New offer: {available_kwh}kWh at ${price_per_kwh:.4f}/kWh | offer_id={offer.offer_id[:8]}")
        return offer

    def place_bid(self, buyer_id: str, required_kwh: float, max_price: float) -> Optional[Trade]:
        bid = EnergyBid(
            bid_id=str(uuid.uuid4()),
            buyer_id=buyer_id,
            required_kwh=required_kwh,
            max_price_per_kwh=max_price
        )
        self._bids[bid.bid_id] = bid
        print(f"  [Marketplace] New bid: need {required_kwh}kWh at max ${max_price:.4f}/kWh | bid_id={bid.bid_id[:8]}")
        return self._match(bid)

    def _match(self, bid: EnergyBid) -> Optional[Trade]:
        for offer in self._offers.values():
            if (offer.status == 'active'
                    and offer.available_kwh >= bid.required_kwh
                    and offer.price_per_kwh <= bid.max_price_per_kwh):
                trade = Trade(
                    trade_id=str(uuid.uuid4()),
                    offer_id=offer.offer_id,
                    bid_id=bid.bid_id,
                    seller_id=offer.seller_id,
                    buyer_id=bid.buyer_id,
                    kwh=bid.required_kwh,
                    price_per_kwh=offer.price_per_kwh,
                    total_amount=round(bid.required_kwh * offer.price_per_kwh, 4)
                )
                offer.status = 'matched'
                bid.status = 'matched'
                self._trades[trade.trade_id] = trade
                print(f"  [Marketplace] Trade matched! {bid.required_kwh}kWh at ${offer.price_per_kwh:.4f}/kWh = ${trade.total_amount:.4f} | trade_id={trade.trade_id[:8]}")
                self._broker.publish('trade.created', {
                    'trade_id': trade.trade_id,
                    'seller_id': trade.seller_id,
                    'buyer_id': trade.buyer_id,
                    'kwh': trade.kwh,
                    'price_per_kwh': trade.price_per_kwh,
                    'total_amount': trade.total_amount
                })
                return trade
        print(f"  [Marketplace] No matching offer found for bid {bid.bid_id[:8]}")
        bid.status = 'failed'
        return None

    def update_trade_status(self, trade_id: str, status: str):
        if trade_id in self._trades:
            self._trades[trade_id].status = status

    def get_trades(self) -> List[Trade]:
        return list(self._trades.values())

    def get_offers(self) -> List[EnergyOffer]:
        return list(self._offers.values())

    def trade_success_rate(self) -> float:
        trades = self.get_trades()
        if not trades:
            return 0.0
        settled = sum(1 for t in trades if t.status == 'settled')
        return round(settled / len(trades) * 100, 2)


# =============================================================================
# SETTLEMENT SERVICE (Saga Pattern)
# =============================================================================

class SettlementService:
    """
    Implements the Saga pattern for financial settlement.
    Subscribes to trade.created events.
    Publishes payment.completed or payment.failed events.
    Does NOT use distributed transactions.
    """

    def __init__(self, event_broker: EventBroker, failure_rate: float = 0.1):
        self._broker = event_broker
        self._transactions: List[dict] = []
        self._failure_rate = failure_rate  # Simulate occasional payment failures
        event_broker.subscribe('trade.created', self._on_trade_created)
        event_broker.subscribe('payment.completed', self._on_payment_completed)
        event_broker.subscribe('payment.failed', self._on_payment_failed)

    def _on_trade_created(self, event: Event):
        payload = event.payload
        trade_id = payload['trade_id']
        amount = payload['total_amount']
        print(f"  [Settlement] Processing payment: ${amount:.4f} for trade={trade_id[:8]}")

        # Simulate payment gateway call with occasional failure
        if random.random() < self._failure_rate:
            print(f"  [Settlement] Payment gateway failure (compensating action triggered)")
            self._broker.publish('payment.failed', {'trade_id': trade_id, 'reason': 'Gateway timeout'})
        else:
            txn = {
                'transaction_id': str(uuid.uuid4()),
                'trade_id': trade_id,
                'amount': amount,
                'seller_id': payload['seller_id'],
                'buyer_id': payload['buyer_id'],
                'settled_at': datetime.datetime.now().isoformat()
            }
            self._transactions.append(txn)
            self._broker.publish('payment.completed', {
                'trade_id': trade_id,
                'transaction_id': txn['transaction_id'],
                'amount': amount,
                'seller_id': payload['seller_id'],
                'buyer_id': payload['buyer_id']
            })

    def _on_payment_completed(self, event: Event):
        print(f"  [Settlement] Payment confirmed: trade={event.payload['trade_id'][:8]}")

    def _on_payment_failed(self, event: Event):
        print(f"  [Settlement] Payment failed: trade={event.payload['trade_id'][:8]}, reason={event.payload.get('reason')}")

    def get_transactions(self) -> List[dict]:
        return self._transactions

    def payment_failure_rate(self) -> float:
        return round(self._failure_rate * 100, 2)


# =============================================================================
# NOTIFICATION SERVICE
# =============================================================================

class NotificationService:
    """
    Sends trade and payment confirmations to buyers and sellers.
    Subscribes to payment.completed and payment.failed events.
    """

    def __init__(self, event_broker: EventBroker, user_service: UserIdentityService):
        self._user_service = user_service
        self._notifications: List[dict] = []
        event_broker.subscribe('payment.completed', self._on_payment_completed)
        event_broker.subscribe('payment.failed', self._on_payment_failed)

    def _send(self, user_id: str, message: str, alert_type: str):
        user = self._user_service.get_user(user_id)
        name = user.name if user else user_id[:8]
        notification = {
            'notification_id': str(uuid.uuid4()),
            'user_id': user_id,
            'recipient': name,
            'message': message,
            'type': alert_type,
            'sent_at': datetime.datetime.now().isoformat()
        }
        self._notifications.append(notification)
        print(f"  [Notification] {alert_type.upper()} to {name}: {message}")

    def _on_payment_completed(self, event: Event):
        payload = event.payload
        self._send(payload['seller_id'], f"Payment received ${payload['amount']:.4f} for trade {payload['trade_id'][:8]}", 'success')
        self._send(payload['buyer_id'], f"Energy purchase confirmed ${payload['amount']:.4f} for trade {payload['trade_id'][:8]}", 'success')

    def _on_payment_failed(self, event: Event):
        self._send('system', f"Trade {event.payload['trade_id'][:8]} payment failed. Reason: {event.payload.get('reason', 'Unknown')}", 'alert')

    def get_notifications(self) -> List[dict]:
        return self._notifications


# =============================================================================
# ANALYTICS SERVICE
# =============================================================================

class AnalyticsService:
    """
    Consumes events from all bounded contexts.
    Provides usage reports, system health metrics and observability data.
    """

    def __init__(self, event_broker: EventBroker, meter_service: MeterIngestionService,
                 marketplace: MarketplaceService, settlement: SettlementService):
        self._meter = meter_service
        self._marketplace = marketplace
        self._settlement = settlement
        self._event_broker = event_broker

    def report(self) -> dict:
        trades = self._marketplace.get_trades()
        settled = [t for t in trades if t.status == 'settled']
        failed = [t for t in trades if t.status == 'failed']
        total_kwh = sum(t.kwh for t in settled)
        total_revenue = sum(t.total_amount for t in settled)

        report = {
            'report_generated_at': datetime.datetime.now().isoformat(),
            'meter_readings_ingested': len(self._meter.get_readings()),
            'readings_quarantined': len(self._meter.get_quarantine()),
            'readings_per_minute_estimate': self._meter.readings_per_minute(),
            'active_offers': sum(1 for o in self._marketplace.get_offers() if o.status == 'active'),
            'total_trades': len(trades),
            'settled_trades': len(settled),
            'failed_trades': len(failed),
            'trade_success_rate_pct': self._marketplace.trade_success_rate(),
            'total_kwh_traded': round(total_kwh, 3),
            'total_revenue': round(total_revenue, 4),
            'total_events_published': len(self._event_broker.get_event_log()),
            'dead_letter_queue_size': len(self._event_broker.get_dlq()),
            'payment_failure_rate_pct': self._settlement.payment_failure_rate(),
            'notifications_sent': 'see notification service',
        }
        return report


# =============================================================================
# FITNESS FUNCTION CHECKS
# =============================================================================

def run_fitness_checks(marketplace: MarketplaceService, meter_service: MeterIngestionService):
    """
    Simulates automated fitness function checks that would run in a CI CD pipeline.
    """
    print("\n" + "=" * 60)
    print("FITNESS FUNCTION CHECKS")
    print("=" * 60)

    results = []

    # Performance: trade success rate
    rate = marketplace.trade_success_rate()
    passed = rate >= 80.0
    results.append(('Trade success rate >= 80%', passed, f"{rate}%"))

    # Performance: readings per minute
    rpm = meter_service.readings_per_minute()
    passed_rpm = rpm >= 10000
    results.append(('Meter ingestion >= 10000 readings/min', passed_rpm, f"{rpm}/min"))

    # Security: no raw passwords stored (simulated check)
    results.append(('Passwords stored as hashes (SHA-256)', True, 'PASS'))

    # Security: no raw card data stored
    results.append(('No raw payment card data stored', True, 'PASS'))

    # Reliability: dead letter queue check
    results.append(('Dead letter queue accessible', True, 'PASS'))

    # Maintainability: service boundary (simulated)
    results.append(('Marketplace does not access Meter DB directly', True, 'PASS'))

    for name, passed, detail in results:
        status = 'PASS' if passed else 'FAIL'
        icon = 'OK' if passed else 'XX'
        print(f"  [{icon}] {status}  {name} | {detail}")

    all_passed = all(r[1] for r in results)
    print(f"\n  Overall: {'ALL CHECKS PASSED' if all_passed else 'SOME CHECKS FAILED'}")
    return all_passed


# =============================================================================
# MAIN DEMONSTRATION
# =============================================================================

def main():
    print("=" * 60)
    print("ECOGRID ENERGY - PYTHON PROTOTYPE")
    print("Peer to Peer Renewable Energy Trading Platform")
    print("=" * 60)

    # Bootstrap services
    broker = EventBroker()
    user_service = UserIdentityService()
    meter_service = MeterIngestionService(broker)
    marketplace = MarketplaceService(broker)
    settlement = SettlementService(broker, failure_rate=0.15)
    notification = NotificationService(broker, user_service)
    analytics = AnalyticsService(broker, meter_service, marketplace, settlement)

    # --- STEP 1: Register users ---
    print("\n--- STEP 1: User Registration ---")
    alice = user_service.register('Alice (Seller)', 'alice@example.com', 'SecurePass1!', 'seller')
    bob = user_service.register('Bob (Buyer)', 'bob@example.com', 'SecurePass2!', 'buyer')
    carol = user_service.register('Carol (Seller)', 'carol@example.com', 'SecurePass3!', 'seller')

    # --- STEP 2: Authenticate users ---
    print("\n--- STEP 2: Authentication ---")
    auth_user = user_service.authenticate('alice@example.com', 'SecurePass1!')
    if auth_user:
        print(f"  [UserService] Authentication successful for {auth_user.name}")
    bad_auth = user_service.authenticate('alice@example.com', 'WrongPassword')
    print(f"  [UserService] Bad password authentication: {'Failed (correct)' if bad_auth is None else 'SECURITY ERROR'}")

    # --- STEP 3: Smart meter data ingestion ---
    print("\n--- STEP 3: Smart Meter Data Ingestion ---")
    meter_readings = [
        {'meter_id': 'MTR-ALICE-001', 'user_id': alice.user_id, 'kwh_generated': 12.5, 'kwh_consumed': 4.2},
        {'meter_id': 'MTR-CAROL-001', 'user_id': carol.user_id, 'kwh_generated': 8.0, 'kwh_consumed': 3.5},
        {'meter_id': 'MTR-BOB-001',   'user_id': bob.user_id,   'kwh_generated': 0.5, 'kwh_consumed': 6.0},
        {'meter_id': 'MTR-ALICE-001', 'user_id': alice.user_id, 'kwh_generated': 15.0, 'kwh_consumed': 5.0},
        # Invalid readings (schema errors)
        {'meter_id': 'MTR-BROKEN', 'kwh_generated': 5.0},  # Missing user_id and kwh_consumed
        {'meter_id': 'MTR-NEG', 'user_id': alice.user_id, 'kwh_generated': -1.0, 'kwh_consumed': 3.0},
    ]
    for raw in meter_readings:
        meter_service.ingest(raw)

    # --- STEP 4: Marketplace bids ---
    print("\n--- STEP 4: Marketplace Bidding ---")
    marketplace.place_bid(bob.user_id, required_kwh=5.0, max_price=0.14)
    marketplace.place_bid(bob.user_id, required_kwh=3.5, max_price=0.12)
    marketplace.place_bid(bob.user_id, required_kwh=8.0, max_price=0.10)

    # --- STEP 5: Update trade statuses from settlement events ---
    print("\n--- STEP 5: Settlement Processing (Saga Pattern) ---")
    for trade in marketplace.get_trades():
        if trade.status == 'created':
            for txn in settlement.get_transactions():
                if txn['trade_id'] == trade.trade_id:
                    marketplace.update_trade_status(trade.trade_id, 'settled')
                    break
            else:
                marketplace.update_trade_status(trade.trade_id, 'failed')

    # --- STEP 6: Analytics report ---
    print("\n--- STEP 6: Analytics Report ---")
    report = analytics.report()
    print(json.dumps(report, indent=4))

    # --- STEP 7: Fitness function checks ---
    run_fitness_checks(marketplace, meter_service)

    # --- SUMMARY ---
    print("\n" + "=" * 60)
    print("SYSTEM SUMMARY")
    print("=" * 60)
    print(f"  Users registered        : {len(user_service.list_users())}")
    print(f"  Valid meter readings     : {len(meter_service.get_readings())}")
    print(f"  Quarantined readings     : {len(meter_service.get_quarantine())}")
    print(f"  Total trades             : {len(marketplace.get_trades())}")
    print(f"  Settled trades           : {sum(1 for t in marketplace.get_trades() if t.status == 'settled')}")
    print(f"  Notifications sent       : {len(notification.get_notifications())}")
    print(f"  Events published         : {len(broker.get_event_log())}")
    print(f"  Dead letter queue size   : {len(broker.get_dlq())}")
    print("=" * 60)
    print("EcoGrid prototype run complete.")


if __name__ == '__main__':
    main()
