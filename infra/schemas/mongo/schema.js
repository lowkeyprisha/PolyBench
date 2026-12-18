/* =============================================================================
 * PolyBench / MongoDB 7 — schema manager (collections, validators, indexes).
 *
 * Run by infra/scripts/schema.sh through mongosh inside the mongo container:
 *   PB_ACTION  = reset | finalize | migrate | status
 *   PB_PROFILE = baseline | optimized          (required for reset and migrate)
 *
 * Logical model: the document-native design, the same in both profiles.
 *   users, products        one document per row, product attributes as a sub-document
 *   orders                 line items EMBEDDED as an array, so "order + its items" is
 *                          one document read/write (SQL needs orders JOIN order_items)
 *   inventory_ledger       its own collection, written alongside products and orders
 *                          in the multi-document checkout transaction (W5)
 *
 * Profiles change PHYSICAL design only, just like the SQL profiles, so a
 * baseline-vs-optimized delta isolates the effect of indexing:
 *   baseline   _id index only (the counterpart of PK-only SQL tables)
 *   optimized  compound indexes for the W2 and W4 access paths, keys in ESR order
 * Single-node MongoDB has no declarative range partitioning. Range sharding on
 * created_at is the distributed equivalent and is out of scope for a one-node benchmark.
 *
 * Validators mirror the SQL column types and CHECK constraints so every engine
 * enforces the same integrity rules on writes (validation has a cost to measure).
 * ========================================================================== */
'use strict';

const DB_NAME = process.env.MONGO_INITDB_DATABASE || 'polybench';
const ACTION = process.env.PB_ACTION || '';
const REQUESTED_PROFILE = process.env.PB_PROFILE || '';
const SCHEMA_VERSION = '1';
const PROFILES = ['baseline', 'optimized'];
const MAJORITY = { w: 'majority', wtimeout: 120000 };

const pb = db.getSiblingDB(DB_NAME);

// ---- shared JSON-schema fragments ---------------------------------------------
const int64 = { bsonType: ['int', 'long'] }; // drivers encode small ints as int32
const intMin = (minimum) => ({ bsonType: ['int', 'long'], minimum });
const str = (maxLength) => ({ bsonType: 'string', maxLength });
const fixedStr = (len) => ({ bsonType: 'string', minLength: len, maxLength: len });
const date = { bsonType: 'date' };

const TIERS = ['standard', 'plus', 'premium'];
const ORDER_STATUSES = ['cart', 'pending', 'paid', 'shipped', 'delivered', 'cancelled', 'returned'];
const PAYMENT_METHODS = ['none', 'card', 'paypal', 'apple_pay', 'gift_card', 'bank_transfer'];
const LEDGER_REASONS = ['initial', 'restock', 'sale', 'return', 'adjustment'];

const VALIDATORS = {
  users: {
    bsonType: 'object',
    required: ['_id', 'email', 'full_name', 'country_code', 'city', 'tier', 'created_at'],
    properties: {
      _id: int64,
      email: str(254),
      full_name: str(120),
      country_code: fixedStr(2),
      city: str(80),
      tier: { enum: TIERS },
      created_at: date,
    },
  },

  products: {
    bsonType: 'object',
    required: ['_id', 'sku', 'name', 'category', 'brand', 'price_cents', 'stock',
      'attributes', 'description', 'created_at', 'updated_at'],
    properties: {
      _id: int64,
      sku: str(24),
      name: str(160),
      category: str(48),
      brand: str(48),
      price_cents: intMin(1),
      stock: intMin(0),
      attributes: { bsonType: 'object' },
      description: { bsonType: 'string' },
      created_at: date,
      updated_at: date,
    },
  },

  orders: {
    bsonType: 'object',
    required: ['_id', 'user_id', 'status', 'currency', 'payment_method', 'item_count',
      'total_cents', 'shipping', 'items', 'created_at', 'updated_at'],
    properties: {
      _id: int64,
      user_id: int64,
      status: { enum: ORDER_STATUSES },
      currency: fixedStr(3),
      payment_method: { enum: PAYMENT_METHODS },
      item_count: intMin(1),
      total_cents: intMin(0),
      shipping: {
        bsonType: 'object',
        required: ['city', 'postal_code', 'country'],
        properties: {
          city: str(80),
          postal_code: str(12),
          country: fixedStr(2),
        },
      },
      items: {
        bsonType: 'array',
        minItems: 1,
        items: {
          bsonType: 'object',
          required: ['line_no', 'product_id', 'quantity', 'unit_price_cents'],
          properties: {
            line_no: intMin(1),
            product_id: int64,
            quantity: { bsonType: ['int', 'long'], minimum: 1, maximum: 100 },
            unit_price_cents: intMin(1),
          },
        },
      },
      created_at: date,
      updated_at: date,
    },
  },

  inventory_ledger: {
    bsonType: 'object',
    required: ['_id', 'product_id', 'delta', 'reason', 'created_at'],
    properties: {
      _id: int64,
      product_id: int64,
      order_id: { bsonType: ['int', 'long', 'null'] },
      delta: { bsonType: ['int', 'long'], not: { enum: [0] } },
      reason: { enum: LEDGER_REASONS },
      created_at: date,
    },
  },
};

// ---- per-profile secondary indexes (names match the SQL indexes) --------------
const PROFILE_INDEXES = {
  baseline: {},
  optimized: {
    // W2 order history. ESR rule: Equality (user_id, status) -> Sort (created_at desc)
    // -> Range (created_at). Sort and range share a field, so a single index both
    // bounds the range and returns documents pre-sorted; limit(20) stops early.
    orders: [
      { key: { user_id: 1, status: 1, created_at: -1 }, name: 'idx_orders_user_status_created' },
    ],
    // W4 inventory audit: latest stock movements for a product.
    inventory_ledger: [
      { key: { product_id: 1, created_at: -1 }, name: 'idx_ledger_product_created' },
    ],
  },
};

// ---- helpers ----------------------------------------------------------------------
function log(msg) {
  print(`[mongo] ${msg}`);
}

function requireProfile(profile) {
  if (!PROFILES.includes(profile)) {
    throw new Error(`PB_PROFILE must be one of ${PROFILES.join('|')}, got '${profile}'`);
  }
}

function setMeta(key, value) {
  pb.polybench_meta.updateOne(
    { _id: key },
    { $set: { value, updated_at: new Date() } },
    { upsert: true, writeConcern: MAJORITY },
  );
}

function getMeta(key) {
  const doc = pb.polybench_meta.findOne({ _id: key });
  return doc ? doc.value : null;
}

function activeProfile() {
  const profile = getMeta('profile');
  if (!profile) {
    throw new Error(`no PolyBench schema in database '${DB_NAME}': run 'make schema' first`);
  }
  return profile;
}

// Brings every managed collection's secondary indexes to exactly the profile's set.
function applyIndexes(profile) {
  const wanted = PROFILE_INDEXES[profile];
  for (const coll of Object.keys(VALIDATORS)) {
    const specs = wanted[coll] || [];
    const wantedNames = new Set(specs.map((s) => s.name));
    for (const ix of pb.getCollection(coll).getIndexes()) {
      if (ix.name !== '_id_' && !wantedNames.has(ix.name)) {
        pb.getCollection(coll).dropIndex(ix.name);
        log(`dropped index ${coll}.${ix.name}`);
      }
    }
    if (specs.length > 0) {
      const started = Date.now();
      // Creating an index that already exists with the same name and key is a no-op.
      pb.runCommand({ createIndexes: coll, indexes: specs, writeConcern: MAJORITY });
      log(`ensured ${specs.map((s) => s.name).join(', ')} on ${coll} (${Date.now() - started} ms)`);
    }
  }
}

// Flush dirty data to disk: the counterpart of PostgreSQL CHECKPOINT after a load.
function flushToDisk() {
  pb.adminCommand({ fsync: 1 });
}

// ---- actions ------------------------------------------------------------------------
function reset(profile) {
  requireProfile(profile);
  pb.dropDatabase(MAJORITY);
  for (const [name, schema] of Object.entries(VALIDATORS)) {
    pb.createCollection(name, {
      validator: { $jsonSchema: schema },
      validationLevel: 'strict',
      validationAction: 'error',
      writeConcern: MAJORITY,
    });
  }
  pb.createCollection('polybench_meta', { writeConcern: MAJORITY });
  setMeta('schema_version', SCHEMA_VERSION);
  setMeta('profile', profile);
  setMeta('schema_state', 'pre_load');
  log(`reset database '${DB_NAME}' (profile=${profile}, ${Object.keys(VALIDATORS).length} validated collections)`);
}

function finalize() {
  const profile = activeProfile();
  applyIndexes(profile);
  flushToDisk();
  setMeta('schema_state', 'ready');
  log(`finalized profile=${profile}`);
}

function migrate(profile) {
  requireProfile(profile);
  const current = activeProfile();
  if (current === profile) {
    log(`already on profile=${profile}; nothing to do`);
    return;
  }
  applyIndexes(profile);
  flushToDisk();
  setMeta('profile', profile);
  setMeta('schema_state', 'ready');
  log(`migrated ${current} -> ${profile}`);
}

function status() {
  const meta = pb.polybench_meta.find().sort({ _id: 1 }).toArray();
  if (meta.length === 0) {
    log(`no PolyBench schema in database '${DB_NAME}'`);
    return;
  }
  for (const m of meta) {
    print(`${String(m._id).padEnd(16)} ${String(m.value).padEnd(12)} ${m.updated_at.toISOString()}`);
  }
  print('');
  print(`${'collection'.padEnd(18)}${'docs'.padStart(12)}${'data MB'.padStart(10)}${'disk MB'.padStart(10)}${'index MB'.padStart(10)}  indexes`);
  const mb = (bytes) => (bytes / 1048576).toFixed(1);
  for (const coll of Object.keys(VALIDATORS)) {
    const [stats] = pb.getCollection(coll)
      .aggregate([{ $collStats: { storageStats: {}, count: {} } }])
      .toArray();
    const s = stats.storageStats;
    const indexes = pb.getCollection(coll).getIndexes()
      .map((ix) => `${ix.name} ${JSON.stringify(ix.key)}`)
      .join('; ');
    print(`${coll.padEnd(18)}${String(stats.count).padStart(12)}${mb(s.size).padStart(10)}`
      + `${mb(s.storageSize).padStart(10)}${mb(s.totalIndexSize).padStart(10)}  ${indexes}`);
  }
}

// ---- dispatch ---------------------------------------------------------------------
let exitCode = 0;
try {
  switch (ACTION) {
    case 'reset': reset(REQUESTED_PROFILE); break;
    case 'finalize': finalize(); break;
    case 'migrate': migrate(REQUESTED_PROFILE); break;
    case 'status': status(); break;
    default: throw new Error(`unknown PB_ACTION '${ACTION}' (expected reset|finalize|migrate|status)`);
  }
} catch (err) {
  print(`[mongo] ERROR: ${err.message}`);
  exitCode = 1;
}
quit(exitCode);
