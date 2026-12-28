import { RISK_CONFIG_FIXTURE } from './riskConfig.testSupport'
import { validateOrder } from './validateOrder'

function assert(condition: unknown, message: string): void {
  if (!condition) throw new Error(message)
}

async function run(): Promise<void> {
  {
    const result = await validateOrder({
    symbol: '4953',
    side: 'buy',
    shares: 209,
    limitPrice: 141.6,
    refClose: 141.5,
    avgVolume20d: 100_000,
    }, RISK_CONFIG_FIXTURE)

    assert(result.approved, 'odd-lot buy should be legal when it can be represented as TW order legs')
    assert(result.adjustedOrder?.limitPrice === 141.5, 'buy limit should snap down to legal TW tick')
    assert(!result.violations.some((v) => v.gate === 'G7'), 'G7 must not reject legal odd-lot orders')
  }

  {
    const result = await validateOrder({
      symbol: '2330',
      side: 'buy',
      shares: 1000,
      limitPrice: 8.1599999,
      refClose: 8.16,
      avgVolume20d: 100_000,
    }, RISK_CONFIG_FIXTURE)

    assert(result.adjustedOrder?.limitPrice === 8.15, 'sub-tick buy limit must floor to the lower legal tick')
    assert(
      result.violations.some((v) => v.gate === 'G6' && v.severity === 'adjust' && v.allowedValue === 8.15),
      'a tick normalization that changes the price must record the G6 adjust reason',
    )
  }

  {
    const result = await validateOrder({
      symbol: '2330',
      side: 'buy',
      shares: 1000,
      limitPrice: 0.1 + 0.2,
      refClose: 0.3,
      avgVolume20d: 100_000,
    }, RISK_CONFIG_FIXTURE)

    assert(result.approved && result.adjustedOrder === null, 'float noise on a legal tick needs no adjusted order')
    assert(!result.violations.some((v) => v.gate === 'G6'), 'float noise must not be reported as a tick adjustment')
  }

  {
    const result = await validateOrder({
    symbol: '2330',
    side: 'buy',
    shares: 301,
    limitPrice: 1000,
    refClose: 1000,
    avgVolume20d: 100_000,
    }, RISK_CONFIG_FIXTURE)

    assert(!result.approved, 'buy order above NT$300,000 must be blocked by G5')
    assert(result.violations.some((v) => v.gate === 'G5'), 'buy-side fat-finger cap must be enforced')
  }

  {
    const result = await validateOrder({
      symbol: '2330',
      side: 'buy',
      shares: 500,
      limitPrice: 800,
      refClose: 800,
      avgVolume20d: 100_000,
      sizingAuthorization: {
        owner: 'sparse_allocator',
        authorizedValue: 400_000,
        portfolioValue: 2_000_000,
      },
    }, RISK_CONFIG_FIXTURE)

    assert(result.approved, 'allocator-authorized NT$400,000 high-price odd-lot target must not be clipped by the manual NT$300,000 guard')
    assert(
      !result.violations.some((v) => v.gate === 'G5'),
      'valid sparse authorization must override only the manual absolute-value guard',
    )
  }

  {
    const result = await validateOrder({
      symbol: '2330',
      side: 'buy',
      shares: 500,
      limitPrice: 800,
      refClose: 800,
      avgVolume20d: 100_000,
      sizingAuthorization: {
        owner: 'sparse_allocator',
        authorizedValue: 400_000,
        portfolioValue: 1_000_000,
      },
    }, RISK_CONFIG_FIXTURE)

    assert(!result.approved, 'sparse authorization must still obey maxSingleNamePct')
    assert(
      result.violations.some((v) => v.gate === 'G5' && v.allowedValue === 250_000),
      'sparse authorization must be bounded by the portfolio single-name limit',
    )
  }

  {
    const result = await validateOrder({
    symbol: '4953',
    side: 'sell',
    shares: 3209,
    limitPrice: 141.6,
    refClose: 141.5,
    avgVolume20d: 100_000,
    }, RISK_CONFIG_FIXTURE)

    assert(!result.approved, 'oversized sell should still respect fat-finger cap')
    assert(result.adjustedOrder === null, 'blocked orders should not expose an adjusted order')
    assert(result.violations.some((v) => v.gate === 'G5'), 'fat-finger cap should remain active')
    assert(!result.violations.some((v) => v.gate === 'G7'), 'mixed board/odd sell quantity should be legal')
  }

  // H1c: G7 never rejects odd lots. Any whole share count splits into board/odd legs, so
  // the enforceRegularLots branch cannot fire; less than one whole share is G7 via the
  // zero-share guard. Live sizes from floor(Paper shares x ratio): 1, 999, 1001 stay legal.
  assert(RISK_CONFIG_FIXTURE.order.enforceRegularLots === true, 'fixture must keep G7 enabled')
  for (const shares of [1, 999, 1000, 1001, 1999]) {
    const result = await validateOrder({
      symbol: '4953', side: 'sell', shares, limitPrice: 10, refClose: 10, avgVolume20d: 10_000_000,
    }, RISK_CONFIG_FIXTURE)
    assert(!result.violations.some((v) => v.gate === 'G7'), `G7 must not reject ${shares} shares`)
  }
  for (const shares of [0.5, 0.999]) {
    const result = await validateOrder({
      symbol: '4953', side: 'sell', shares, limitPrice: 10, refClose: 10, avgVolume20d: 10_000_000,
    }, RISK_CONFIG_FIXTURE)
    assert(result.violations.some((v) => v.gate === 'G7'), `G7 must reject ${shares} shares (no whole share)`)
  }
}

run().catch((error) => {
  console.error(error)
  process.exit(1)
})
