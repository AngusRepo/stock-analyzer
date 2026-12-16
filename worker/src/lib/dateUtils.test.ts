import assert from 'node:assert/strict'
import test from 'node:test'
import { getAvailableCash, getSettlementDate } from './dateUtils'
import { l4NativeFixture } from './l4NativeFixture.testSupport'

function insertSettlement(
  f: ReturnType<typeof l4NativeFixture>,
  row: {
    accountId?: number
    orderId: number
    symbol?: string
    side: 'buy' | 'sell'
    amount: number
    tradeDate: string
    settlementDate: string
    settled?: number
  },
) {
  f.sqls.paper
    .prepare(
      `INSERT INTO paper_settlements(account_id,order_id,symbol,side,amount,trade_date,settlement_date,settled)
       VALUES(?,?,?,?,?,?,?,?)`,
    )
    .run(
      row.accountId ?? 1,
      row.orderId,
      row.symbol ?? '2330',
      row.side,
      row.amount,
      row.tradeDate,
      row.settlementDate,
      row.settled ?? 0,
    )
}

test('Card #711 S1-S4: getAvailableCash unlocks T and T-1 sell proceeds settling <= S without asymmetric buy-date coupling', async () => {
  const T = '2026-10-14' // Wednesday -> T+1 = 2026-10-15, S = T+2 = 2026-10-16
  const T_MINUS_1 = '2026-10-13'
  const T_PLUS_1 = '2026-10-15'
  const T_PLUS_2 = '2026-10-16'

  // S1: settledCash=100k, T-day sell 200k (settles T+2), no buys -> 300,000
  {
    const f = l4NativeFixture()
    try {
      f.sqls.paper.exec('UPDATE paper_accounts SET cash=100000 WHERE id=1')
      insertSettlement(f, { orderId: 1, side: 'sell', amount: 200_000, tradeDate: T, settlementDate: T_PLUS_2 })
      assert.equal(await getAvailableCash(f.env.PAPER_DB, 1, { tradeDate: T, kv: f.env.KV }), 300_000)
    } finally {
      f.close()
    }
  }

  // S2: settledCash=100k, T-day sell 200k (T+2) + T-day buy 10k (T+2) -> 290,000
  {
    const f = l4NativeFixture()
    try {
      f.sqls.paper.exec('UPDATE paper_accounts SET cash=100000 WHERE id=1')
      insertSettlement(f, { orderId: 1, side: 'sell', amount: 200_000, tradeDate: T, settlementDate: T_PLUS_2 })
      insertSettlement(f, { orderId: 2, side: 'buy', amount: 10_000, tradeDate: T, settlementDate: T_PLUS_2 })
      assert.equal(await getAvailableCash(f.env.PAPER_DB, 1, { tradeDate: T, kv: f.env.KV }), 290_000)
    } finally {
      f.close()
    }
  }

  // S3: settledCash=100k, T-1 sell 200k (settles T+1 < S), no buys -> 300,000
  {
    const f = l4NativeFixture()
    try {
      f.sqls.paper.exec('UPDATE paper_accounts SET cash=100000 WHERE id=1')
      insertSettlement(f, { orderId: 1, side: 'sell', amount: 200_000, tradeDate: T_MINUS_1, settlementDate: T_PLUS_1 })
      assert.equal(await getAvailableCash(f.env.PAPER_DB, 1, { tradeDate: T, kv: f.env.KV }), 300_000)
    } finally {
      f.close()
    }
  }

  // S4: settledCash=100k, T-1 sell 200k (T+1) + T-day buy 10k (T+2) -> 290,000
  {
    const f = l4NativeFixture()
    try {
      f.sqls.paper.exec('UPDATE paper_accounts SET cash=100000 WHERE id=1')
      insertSettlement(f, { orderId: 1, side: 'sell', amount: 200_000, tradeDate: T_MINUS_1, settlementDate: T_PLUS_1 })
      insertSettlement(f, { orderId: 2, side: 'buy', amount: 10_000, tradeDate: T, settlementDate: T_PLUS_2 })
      assert.equal(await getAvailableCash(f.env.PAPER_DB, 1, { tradeDate: T, kv: f.env.KV }), 290_000)
    } finally {
      f.close()
    }
  }
})

test('Card #711 edge cases: future settlement_date > S (e.g. holiday KV shift) prevents spending later sells and reserves future buys', async () => {
  const S = '2026-10-16'
  const S_PLUS_1 = '2026-10-19'
  const S_PLUS_2 = '2026-10-20'

  // E1: unsettled sell at S+1 cannot be spent by a buy settling at S
  {
    const f = l4NativeFixture()
    try {
      f.sqls.paper.exec('UPDATE paper_accounts SET cash=100000 WHERE id=1')
      insertSettlement(f, { orderId: 1, side: 'sell', amount: 200_000, tradeDate: '2026-10-14', settlementDate: S_PLUS_1 })
      assert.equal(await getAvailableCash(f.env.PAPER_DB, 1, { settlementDate: S }), 100_000)
    } finally {
      f.close()
    }
  }

  // E2: unsettled buy at S+1 reduces min C(d) so cash remains reserved for S+1
  {
    const f = l4NativeFixture()
    try {
      f.sqls.paper.exec('UPDATE paper_accounts SET cash=100000 WHERE id=1')
      insertSettlement(f, { orderId: 1, side: 'buy', amount: 40_000, tradeDate: '2026-10-14', settlementDate: S_PLUS_1 })
      assert.equal(await getAvailableCash(f.env.PAPER_DB, 1, { settlementDate: S }), 60_000)
    } finally {
      f.close()
    }
  }

  // E3: buy 40k at S+1 + sell 100k at S+1 -> C(S)=100k, C(S+1)=160k -> min = 100k
  {
    const f = l4NativeFixture()
    try {
      f.sqls.paper.exec('UPDATE paper_accounts SET cash=100000 WHERE id=1')
      insertSettlement(f, { orderId: 1, side: 'buy', amount: 40_000, tradeDate: '2026-10-14', settlementDate: S_PLUS_1 })
      insertSettlement(f, { orderId: 2, side: 'sell', amount: 100_000, tradeDate: '2026-10-14', settlementDate: S_PLUS_1 })
      assert.equal(await getAvailableCash(f.env.PAPER_DB, 1, { settlementDate: S }), 100_000)
    } finally {
      f.close()
    }
  }

  // E4: buy 40k at S+1 + sell 200k at S+2 -> S+1 buy cannot spend S+2 sell -> C(S)=100k, C(S+1)=60k, C(S+2)=260k -> min = 60k
  {
    const f = l4NativeFixture()
    try {
      f.sqls.paper.exec('UPDATE paper_accounts SET cash=100000 WHERE id=1')
      insertSettlement(f, { orderId: 1, side: 'buy', amount: 40_000, tradeDate: '2026-10-14', settlementDate: S_PLUS_1 })
      insertSettlement(f, { orderId: 2, side: 'sell', amount: 200_000, tradeDate: '2026-10-14', settlementDate: S_PLUS_2 })
      assert.equal(await getAvailableCash(f.env.PAPER_DB, 1, { settlementDate: S }), 60_000)
    } finally {
      f.close()
    }
  }

  // E5: settled rows and other accounts are ignored; simulatedSettlements fold identically into C(d)
  {
    const f = l4NativeFixture()
    try {
      f.sqls.paper.exec('UPDATE paper_accounts SET cash=100000 WHERE id=1')
      insertSettlement(f, { orderId: 1, side: 'sell', amount: 500_000, tradeDate: '2026-10-10', settlementDate: '2026-10-13', settled: 1 })
      insertSettlement(f, { accountId: 2, orderId: 2, side: 'buy', amount: 90_000, tradeDate: '2026-10-14', settlementDate: S })
      assert.equal(
        await getAvailableCash(f.env.PAPER_DB, 1, {
          settlementDate: S,
          simulatedSettlements: [{ settlementDate: S, amount: 75_000, side: 'sell' }],
        }),
        175_000,
      )
    } finally {
      f.close()
    }
  }
})

test('Card #711 holiday and weekend crossing: getSettlementDate and getAvailableCash respect weekends and KV holidays', async () => {
  const f = l4NativeFixture()
  try {
    // 2026-10-08 (Thu) -> without holidays: Fri 10-09 (1), Mon 10-12 (2) -> 2026-10-12
    assert.equal(await getSettlementDate('2026-10-08', f.env.KV), '2026-10-12')

    // With National Day holiday on 2026-10-09 (Fri) AND 2026-10-12 (Mon):
    // Tue 10-13 (1), Wed 10-14 (2) -> S = 2026-10-14
    f.kvs.set('holiday:2026-10-09', '1')
    f.kvs.set('holiday:2026-10-12', '1')
    assert.equal(await getSettlementDate('2026-10-08', f.env.KV), '2026-10-14')

    f.sqls.paper.exec('UPDATE paper_accounts SET cash=100000 WHERE id=1')
    // T-1 (Wed 10-07) sell settles T+1 = Tue 10-13 <= 10-14 -> included
    insertSettlement(f, { orderId: 1, side: 'sell', amount: 150_000, tradeDate: '2026-10-07', settlementDate: '2026-10-13' })
    // T (Thu 10-08) sell settles T+2 = Wed 10-14 <= 10-14 -> included
    insertSettlement(f, { orderId: 2, side: 'sell', amount: 50_000, tradeDate: '2026-10-08', settlementDate: '2026-10-14' })
    // Future sell settling Thu 10-15 > 10-14 -> NOT included
    insertSettlement(f, { orderId: 3, side: 'sell', amount: 80_000, tradeDate: '2026-10-09', settlementDate: '2026-10-15' })

    assert.equal(await getAvailableCash(f.env.PAPER_DB, 1, { tradeDate: '2026-10-08', kv: f.env.KV }), 300_000)

    // If holiday:2026-10-12 is removed afterwards, S moves back to 2026-10-13 -> the 10-14 sell is now > S and excluded!
    f.kvs.delete('holiday:2026-10-12')
    assert.equal(await getSettlementDate('2026-10-08', f.env.KV), '2026-10-13')
    assert.equal(await getAvailableCash(f.env.PAPER_DB, 1, { tradeDate: '2026-10-08', kv: f.env.KV }), 250_000)
  } finally {
    f.close()
  }
})

test('Card #711 EXPLAIN QUERY PLAN: single paper_settlements query uses idx_settlements_account SEARCH (no table SCAN)', () => {
  const f = l4NativeFixture()
  try {
    const plan = f.sqls.paper
      .prepare(
        `EXPLAIN QUERY PLAN
         SELECT
           CASE WHEN settlement_date <= ? THEN ? ELSE settlement_date END AS bucket_date,
           COALESCE(SUM(CASE WHEN side = 'sell' THEN amount ELSE 0 END), 0) AS sell_total,
           COALESCE(SUM(CASE WHEN side = 'buy' THEN amount ELSE 0 END), 0) AS buy_total
         FROM paper_settlements
         WHERE account_id = ? AND settled = 0
         GROUP BY bucket_date
         ORDER BY bucket_date ASC`,
      )
      .all('2026-10-16', '2026-10-16', 1) as Array<{ detail: string }>
    const details = plan.map((r) => r.detail).join(' | ')
    assert.match(details, /SEARCH paper_settlements USING INDEX idx_settlements_account/, details)
    assert.doesNotMatch(details, /SCAN paper_settlements/, details)
  } finally {
    f.close()
  }
})
