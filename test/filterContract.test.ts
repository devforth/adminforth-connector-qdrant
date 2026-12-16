import test from 'node:test';
import assert from 'node:assert/strict';
import { AdminForthDataTypes, buildFilterContractResource, filterContractRows, Filters, matchesFilter, runFilterContract } from 'adminforth';
import QdrantConnector from '../dist/index.js';

// cases which use like/ilike, rightField or insecureRawSQL: the connector does not declare them
const expectedSkipped = [
  'like substring',
  'like percent is literal',
  'like underscore is literal',
  'like backslash is literal',
  'like empty string matches non-NULL rows',
  'ilike',
  'ilike mixed case',
  'ilike underscore is literal',
  'ilike percent is literal',
  'ilike backslash is literal',
  'ilike folds non-ASCII case',
  'eq rightField',
  'ne rightField is distinct from',
  'ne rightField inside and',
  'gt rightField',
  'lte rightField',
  'insecureRawSQL is parenthesized',
];

const PAYLOAD_INDEXES = {
  name: 'keyword', note: 'keyword', qty: 'integer', price: 'float', active: 'bool', created_at: 'datetime', tags: 'keyword', nums: 'integer',
};

// a NULL is stored as a JSON null or as a missing key; payload indexes change how Qdrant evaluates conditions
const collections = [
  { name: 'filter_contract', missingKeys: false, indexed: false },
  { name: 'filter_contract_missing_keys', missingKeys: true, indexed: false },
  { name: 'filter_contract_indexed', missingKeys: false, indexed: true },
];

async function connect() {
  const url = process.env.QDRANT_TEST_URL;
  if (!url) {
    throw new Error('Set QDRANT_TEST_URL to a Qdrant server, for example qdrant://localhost:6333');
  }
  const connector = new QdrantConnector();
  await connector.setupClient(url);
  const startedAt = Date.now();
  while (true) {
    try {
      await connector.client.getCollections();
      return connector;
    } catch (error) {
      if (Date.now() - startedAt > 60_000) {
        throw error;
      }
      await new Promise((resolve) => setTimeout(resolve, 1000));
    }
  }
}

// the connector is read-only, so the rows are written with the Qdrant client
async function createCollection(connector, { name, missingKeys, indexed }) {
  await connector.client.deleteCollection(name);
  await connector.client.createCollection(name, { vectors: { size: 1, distance: 'Dot' } });
  if (indexed) {
    for (const [field, schema] of Object.entries(PAYLOAD_INDEXES)) {
      await connector.client.createPayloadIndex(name, { field_name: field, field_schema: schema, wait: true });
    }
  }
  await connector.client.upsert(name, {
    wait: true,
    points: filterContractRows.map(({ id, ...payload }) => ({
      id,
      vector: [1],
      payload: missingKeys ? Object.fromEntries(Object.entries(payload).filter(([, value]) => value !== null)) : payload,
    })),
  });
  const resource = await buildFilterContractResource(connector);
  return { ...resource, table: name };
}

async function upsertRows(connector, name, rows) {
  await connector.client.upsert(name, { wait: true, points: rows.map(({ id, ...payload }) => ({ id, vector: [1], payload })) });
}

async function customCollection(connector, name, columns, rows) {
  await connector.client.deleteCollection(name);
  await connector.client.createCollection(name, { vectors: { size: 1, distance: 'Dot' } });
  await upsertRows(connector, name, rows);
  return { resourceId: name, table: name, dataSource: 'qdrant', label: name, recordLabel: (record) => String(record.id), options: {}, columns, dataSourceColumns: columns };
}

async function assertMatches(connector, resource, rows, filters) {
  for (const filter of filters) {
    const { data, total } = await connector.getData({
      resource,
      filters: connector.validateAndNormalizeInputFilters(filter),
      sort: [{ field: 'id', direction: 'asc' }],
      limit: 100,
      offset: 0,
      getTotals: true,
    });
    const expected = rows.filter((row) => matchesFilter(row, filter, resource)).map((row) => row.id);
    assert.deepEqual({ ids: data.map((record) => record.id), total }, { ids: expected, total: expected.length }, JSON.stringify(filter));
  }
}

for (const collection of collections) {
  test(`filter contract on ${collection.name}`, async () => {
    const connector = await connect();
    const resource = await createCollection(connector, collection);

    const results = await runFilterContract({ connector, resource });

    assert.deepEqual(results.filter((result) => 'ok' in result && !result.ok), []);
    assert.deepEqual(results.filter((result) => 'skipped' in result).map((result) => result.name), expectedSkipped);
  });
}

test('reads records, and writes are rejected because the connector is read-only', async () => {
  const connector = await connect();
  const resource = await createCollection(connector, collections[2]);

  assert.deepEqual(await connector.getRecordByPrimaryKey(resource, '6'), {
    id: 6, name: null, note: 'last', qty: 5, price: 7.25, active: true, created_at: '2024-01-01T10:00:00.000Z', tags: ['red'], nums: [1],
  });
  assert.equal(await connector.getRecordByPrimaryKey(resource, '42'), null);

  const { data, total } = await connector.getData({
    resource,
    filters: connector.validateAndNormalizeInputFilters([]),
    sort: [{ field: 'price', direction: 'desc' }],
    limit: 2,
    offset: 1,
    getTotals: true,
  });
  assert.deepEqual(data.map((record) => record.id), [6, 1]);
  assert.equal(total, 9);

  await assert.rejects(connector.createRecord({ resource, record: { id: 10, name: 'new' }, adminUser: null }), /read-only/);
  await assert.rejects(connector.updateRecord({ resource, recordId: '1', newValues: { name: 'changed' } }), /read-only/);
  await assert.rejects(connector.deleteRecord({ resource, recordId: '1' }), /read-only/);
});

for (const collection of [collections[0], collections[2]]) {
  test(`an array holding a null item is not NULL on ${collection.name}`, async () => {
    const connector = await connect();
    const resource = await createCollection(connector, collection);
    const nullItems = [{ id: 10, tags: ['red', null], nums: [1, null] }, { id: 11, tags: [null], nums: [null] }];
    await upsertRows(connector, resource.table, nullItems);

    await assertMatches(connector, resource, [...filterContractRows, ...nullItems], ['tags', 'nums'].flatMap((field) => [
      Filters.EQ(field, null), Filters.NEQ(field, null), Filters.IS_EMPTY(field), Filters.IS_NOT_EMPTY(field),
      Filters.IN(field, [null]), Filters.NOT_IN(field, [null]), Filters.IN(field, [field === 'tags' ? 'red' : 1, null]),
    ]));
  });
}

test('an id that no Qdrant point can have matches nothing', async () => {
  const connector = await connect();
  const resource = await createCollection(connector, collections[0]);

  await assertMatches(connector, resource, filterContractRows, [
    Filters.IN('id', [1, -1]), Filters.EQ('id', -1), Filters.NEQ('id', -1), Filters.NOT_IN('id', [2, -1]),
  ]);
  assert.equal(await connector.getRecordByPrimaryKey(resource, 'abc'), null);
  assert.equal(await connector.getRecordByPrimaryKey(resource, ''), null);

  const uuid = '0b8a6a1c-1d3c-4c39-9c41-0e5c0a1b2c3d';
  const stringIds = await customCollection(connector, 'string_ids', [{ name: 'id', type: AdminForthDataTypes.STRING, primaryKey: true }], [{ id: uuid }]);
  await assertMatches(connector, stringIds, [{ id: uuid }], [
    Filters.IN('id', [uuid, 'legacy-key', '', '0b8a6a1c1d3c-4c39-9c41-0e5c0a1b2c3d']), Filters.EQ('id', 'legacy-key'), Filters.NOT_IN('id', ['legacy-key', '']),
  ]);
  assert.deepEqual(await connector.getRecordByPrimaryKey(stringIds, uuid.replaceAll('-', '').toUpperCase()), { id: uuid });
});

test('DECIMAL values are compared as numbers', async () => {
  const connector = await connect();
  const rows = [{ id: 1, amount: 2.5 }, { id: 2, amount: 3 }, { id: 3, amount: null }, { id: 4, amount: 10 }];
  const resource = await customCollection(connector, 'decimals', [
    { name: 'id', type: AdminForthDataTypes.INTEGER, primaryKey: true }, { name: 'amount', type: AdminForthDataTypes.DECIMAL },
  ], rows);

  await assertMatches(connector, resource, rows, [
    Filters.EQ('amount', '2.50'), Filters.EQ('amount', 3), Filters.NEQ('amount', '2.5'), Filters.IN('amount', ['2.5', 10]), Filters.NOT_IN('amount', ['2.5']),
    Filters.GT('amount', '2.5'), Filters.LTE('amount', '3'), Filters.GTE('amount', 10), Filters.LT('amount', '10'),
  ]);
});

test('columns whose names Qdrant cannot quote are sorted locally', async () => {
  const connector = await connect();
  const columns = [{ name: 'id', type: AdminForthDataTypes.INTEGER, primaryKey: true }, { name: 'a"b', type: AdminForthDataTypes.INTEGER }, { name: 'c\\d', type: AdminForthDataTypes.STRING }];
  const resource = await customCollection(connector, 'unquotable_names', columns, [{ id: 1, 'a"b': 2, 'c\\d': 'x' }, { id: 2, 'a"b': 1, 'c\\d': 'y' }]);

  for (const [field, direction, expected] of [['a"b', 'asc', [2, 1]], ['c\\d', 'desc', [2, 1]]]) {
    const { data } = await connector.getData({ resource, filters: connector.validateAndNormalizeInputFilters([]), sort: [{ field, direction }], limit: 10, offset: 0, getTotals: false });
    assert.deepEqual(data.map((record) => record.id), expected);
  }
});
