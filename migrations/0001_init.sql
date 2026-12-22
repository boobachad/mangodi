CREATE TABLE IF NOT EXISTS users (
    id UUID PRIMARY KEY,
    role TEXT NOT NULL CHECK (role IN ('customer', 'restaurant', 'rider', 'admin')),
    name TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE IF NOT EXISTS restaurants (
    id UUID PRIMARY KEY REFERENCES users(id),
    lat DOUBLE PRECISION NOT NULL,
    lng DOUBLE PRECISION NOT NULL,
    avg_prep_seconds INT NOT NULL DEFAULT 600,
    CONSTRAINT chk_restaurants_lat_lng CHECK (lat >= -90 AND lat <= 90 AND lng >= -180 AND lng <= 180)
);

CREATE TABLE IF NOT EXISTS riders (
    id UUID PRIMARY KEY REFERENCES users(id),
    capacity INT NOT NULL DEFAULT 2 CHECK (capacity >= 1),
    active_orders INT NOT NULL DEFAULT 0,
    CONSTRAINT chk_rider_capacity CHECK (active_orders >= 0 AND active_orders <= capacity)
);

CREATE TABLE IF NOT EXISTS rider_routes (
    rider_id UUID PRIMARY KEY REFERENCES riders(id),
    stops JSONB NOT NULL DEFAULT '[]',
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    CONSTRAINT chk_rider_routes_stops_array CHECK (jsonb_typeof(stops) = 'array')
);

CREATE TABLE IF NOT EXISTS orders (
    id UUID PRIMARY KEY,
    customer_id UUID NOT NULL REFERENCES users(id),
    restaurant_id UUID NOT NULL REFERENCES restaurants(id),
    rider_id UUID REFERENCES riders(id),
    status TEXT NOT NULL CHECK (status IN ('PLACED', 'ACCEPTED', 'READY', 'PICKED_UP', 'DELIVERED', 'CANCELLED')),
    payment_status TEXT NOT NULL DEFAULT 'PENDING' CHECK (payment_status IN ('PENDING', 'PAID', 'FAILED', 'REFUND_REQUIRED')),
    total_scaled BIGINT NOT NULL CHECK (total_scaled > 0),
    items JSONB NOT NULL DEFAULT '[]',
    dropoff_lat DOUBLE PRECISION NOT NULL,
    dropoff_lng DOUBLE PRECISION NOT NULL,
    event_seq INT NOT NULL DEFAULT 0,
    paid_at TIMESTAMPTZ,
    ready_at TIMESTAMPTZ,
    assigned_at TIMESTAMPTZ,
    picked_up_at TIMESTAMPTZ,
    promised_delivery_at TIMESTAMPTZ,
    delivered_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    CONSTRAINT chk_paid_before_accept CHECK (status NOT IN ('ACCEPTED', 'READY', 'PICKED_UP', 'DELIVERED') OR payment_status = 'PAID'),
    CONSTRAINT chk_orders_dropoff_lat_lng CHECK (dropoff_lat >= -90 AND dropoff_lat <= 90 AND dropoff_lng >= -180 AND dropoff_lng <= 180),
    CONSTRAINT chk_orders_rider_required CHECK (status NOT IN ('PICKED_UP', 'DELIVERED') OR rider_id IS NOT NULL),
    CONSTRAINT chk_orders_rider_unassigned_early CHECK (status NOT IN ('PLACED', 'ACCEPTED') OR rider_id IS NULL),
    CONSTRAINT chk_orders_ready_at CHECK (status NOT IN ('READY', 'PICKED_UP', 'DELIVERED') OR ready_at IS NOT NULL),
    CONSTRAINT chk_orders_items_array CHECK (jsonb_typeof(items) = 'array')
);

CREATE TABLE IF NOT EXISTS order_events (
    id BIGSERIAL PRIMARY KEY,
    order_id UUID NOT NULL REFERENCES orders(id),
    order_seq INT NOT NULL,
    event_type TEXT NOT NULL,
    actor_id UUID,
    metadata JSONB NOT NULL DEFAULT '{}',
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    UNIQUE (order_id, order_seq)
);

CREATE TABLE IF NOT EXISTS idempotency_keys (
    actor_id UUID NOT NULL,
    key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status_code INT NOT NULL,
    response_body JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (actor_id, key)
);

CREATE TABLE IF NOT EXISTS payment_events (
    event_id TEXT PRIMARY KEY,
    order_id UUID NOT NULL REFERENCES orders(id),
    event_type TEXT NOT NULL,
    amount_scaled BIGINT NOT NULL CHECK (amount_scaled > 0),
    received_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE IF NOT EXISTS dispatch_offers (
    id UUID PRIMARY KEY,
    order_id UUID NOT NULL REFERENCES orders(id),
    rider_id UUID NOT NULL REFERENCES riders(id),
    attempt INT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('PENDING', 'ACCEPTED', 'EXPIRED', 'REJECTED')),
    is_batched BOOLEAN NOT NULL DEFAULT FALSE,
    expires_at TIMESTAMPTZ NOT NULL,
    responded_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    CONSTRAINT chk_dispatch_offers_expires_after_created CHECK (expires_at > created_at)
);

CREATE UNIQUE INDEX IF NOT EXISTS uq_payment_events_one_applied_per_order
    ON payment_events (order_id) WHERE event_type = 'payment.succeeded';

CREATE UNIQUE INDEX IF NOT EXISTS uq_dispatch_offers_one_accepted
    ON dispatch_offers (order_id) WHERE status = 'ACCEPTED';

CREATE UNIQUE INDEX IF NOT EXISTS uq_dispatch_offers_one_pending
    ON dispatch_offers (order_id) WHERE status = 'PENDING';

CREATE UNIQUE INDEX IF NOT EXISTS uq_dispatch_offers_one_pending_per_rider
    ON dispatch_offers (rider_id) WHERE status = 'PENDING';

CREATE INDEX IF NOT EXISTS idx_orders_active_rider
    ON orders (rider_id) WHERE status IN ('READY', 'PICKED_UP');

CREATE INDEX IF NOT EXISTS idx_orders_ready_unassigned
    ON orders (ready_at) WHERE status = 'READY' AND rider_id IS NULL;

CREATE INDEX IF NOT EXISTS idx_dispatch_offers_pending_expires
    ON dispatch_offers (expires_at) WHERE status = 'PENDING';

CREATE INDEX IF NOT EXISTS idx_orders_customer_recent
    ON orders (customer_id, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_orders_restaurant_id
    ON orders (restaurant_id);

CREATE INDEX IF NOT EXISTS idx_dispatch_offers_order_rider
    ON dispatch_offers (order_id, rider_id);

CREATE INDEX IF NOT EXISTS idx_idempotency_keys_created_at
    ON idempotency_keys (created_at);

CREATE INDEX IF NOT EXISTS idx_payment_events_order_id
    ON payment_events (order_id);

CREATE INDEX IF NOT EXISTS idx_orders_closed_updated
    ON orders (updated_at) WHERE status IN ('DELIVERED', 'CANCELLED');
