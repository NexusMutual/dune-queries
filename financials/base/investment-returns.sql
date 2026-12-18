with

prices as (
  select
    block_date,
    avg_eth_usd_price
  from query_4627588 -- Capital Pool - base root
),

capital_pool as (
  select
    date_trunc('month', block_date) as block_month,
    eth_capital_pool,
    lag(eth_capital_pool, 1) over (order by block_date) as eth_capital_pool_prev,
    eth_steth,
    lag(eth_steth, 1) over (order by block_date) as eth_steth_prev,
    eth_reth,
    lag(eth_reth, 1) over (order by block_date) as eth_reth_prev,
    eth_weeth,
    lag(eth_weeth, 1) over (order by block_date) as eth_weeth_prev,
    eth_nxmty,
    lag(eth_nxmty, 1) over (order by block_date) as eth_nxmty_prev,
    eth_aweth,
    lag(eth_aweth, 1) over (order by block_date) as eth_aweth_prev,
    eth_debt_usdc,
    lag(eth_debt_usdc, 1) over (order by block_date) as eth_debt_usdc_prev,
    eth_dai,
    lag(eth_dai, 1) over (order by block_date) as eth_dai_prev,
    eth_usdc,
    lag(eth_usdc, 1) over (order by block_date) as eth_usdc_prev,
    eth_reusde,
    lag(eth_reusde, 1) over (order by block_date) as eth_reusde_prev,
    eth_offchain,
    lag(eth_offchain, 1) over (order by block_date) as eth_offchain_prev
  from (
    select
      block_date,
      avg_capital_pool_eth_total as eth_capital_pool,
      steth_total as eth_steth,
      avg_reth_eth_total as eth_reth,
      avg_weeth_eth_total as eth_weeth,
      nxmty_eth_total as eth_nxmty,
      aave_collateral_weth_total as eth_aweth,
      avg_aave_debt_usdc_eth_total as eth_debt_usdc,
      avg_dai_eth_total as eth_dai,
      avg_usdc_eth_total as eth_usdc,
      avg_reusde_eth_total as eth_reusde,
      avg_offchain_usdc_eth_total as eth_offchain,
      row_number() over (partition by date_trunc('month', block_date) order by block_date desc) as rn
    from query_4627588 -- Capital Pool - base root
  ) t
  where t.rn = 1
  --order by 1 desc
  --limit 12 -- 12 months rolling
),

kiln_rewards as (
  select
    block_month,
    eth_kiln_rewards,
    eth_kiln_rewards_prev
  from query_4872828 -- kiln rewards monthly
),

prices_start_end as (
  select
    date_trunc('month', block_date) as block_month,
    lag(avg_eth_usd_price, 1) over (order by block_date) as eth_usd_price_start, -- start: last of the previous month
    avg_eth_usd_price as eth_usd_price_end -- end: last of the month
  from (
    select
      block_date,
      avg_eth_usd_price,
      row_number() over (partition by date_trunc('month', block_date) order by block_date desc) as rn
    from prices
  ) t
  where rn = 1
),

stables_fx_impact as (
  select
    s.block_month,
    p.eth_usd_price_start,
    p.eth_usd_price_end,
    s.eth_dai_prev * p.eth_usd_price_start / p.eth_usd_price_end - s.eth_dai_prev as eth_dai_fx_change,
    s.eth_usdc_prev * p.eth_usd_price_start / p.eth_usd_price_end - s.eth_usdc_prev as eth_usdc_fx_change,
    s.eth_reusde_prev * p.eth_usd_price_start / p.eth_usd_price_end - s.eth_reusde_prev as eth_reusde_fx_change,
    s.eth_offchain_prev * p.eth_usd_price_start / p.eth_usd_price_end - s.eth_offchain_prev as eth_offchain_fx_change,
    s.eth_debt_usdc_prev * p.eth_usd_price_start / p.eth_usd_price_end - s.eth_debt_usdc_prev as eth_debt_usdc_fx_change
  from capital_pool s
    inner join prices_start_end p on s.block_month = p.block_month
),

aweth_collateral as (
  select
    date_trunc('month', block_time) as block_month,
    sum(if(transaction_type = 'deposit', amount)) as eth_aweth_deposit,
    sum(if(transaction_type in ('withdraw', 'swap_and_repay'), amount)) as eth_aweth_withdraw
  from query_5595175 -- aave supply - base
  where block_time >= timestamp '2024-05-23'
    and coalesce(on_behalf_of, depositor) = 0x51ad1265C8702c9e96Ea61Fe4088C2e22eD4418e -- Advisory Board multisig
    and version = '3'
    and symbol = 'WETH'
  group by 1
),

usdc_debt as (
  select
    date_trunc('month', b.block_time) as block_month,
    -1 * sum(if(b.transaction_type = 'borrow', b.amount) / p.avg_eth_usd_price) as eth_debt_usdc_borrow,
    -1 * sum(if(b.transaction_type = 'repay', b.amount) / p.avg_eth_usd_price) as eth_debt_usdc_repay
  from query_5595264 b -- aave borrow - base
    inner join prices p on date_trunc('day', b.block_time) = p.block_date
  where b.block_time >= timestamp '2024-05-23'
    and coalesce(b.on_behalf_of, b.borrower) = 0x51ad1265C8702c9e96Ea61Fe4088C2e22eD4418e -- Advisory Board multisig
    and b.version = '3'
    and b.symbol = 'USDC'
  group by 1
),

steth_sales_agg as (
  select
    date_trunc('month', block_date) as block_month,
    sum(amount) as amount
  from query_4982562 -- capital pool transfers - base
  --from nexusmutual_ethereum.capital_pool_transfers -- spell misses the Oct-2025 SwapOperator (0xcafea501...)
  where symbol = 'stETH'
    and from_address_type = 'swap operator'
    and to_address_type = 'external'
  group by 1
),

daily_reth_eth_prices as (
  select
    date_trunc('day', call_block_time) as block_date,
    avg(output_0 / 1e18) as avg_reth_eth_price
  from rocketpool_ethereum.RocketTokenRETH_call_getExchangeRate
  where call_block_time >= timestamp '2023-04-18'
  group by 1
),

reth_sales_agg as (
  select
    date_trunc('month', t.block_date) as block_month,
    sum(t.amount * p.avg_reth_eth_price) as amount
  from query_4982562 t -- capital pool transfers - base
  --from nexusmutual_ethereum.capital_pool_transfers t
    inner join daily_reth_eth_prices p on t.block_date = p.block_date
  where t.symbol = 'rETH'
    and t.from_address_type = 'swap operator'
    and t.to_address_type = 'external'
  group by 1
),

daily_weeth_eth_prices as (
  select
    date_trunc('day', call_block_time) as block_date,
    avg(output_0 / 1e18) as avg_weeth_eth_price
  from etherfiwrappedeth_ethereum.WeETH_call_getRate
  where call_block_time >= timestamp '2026-12-17'
    and call_success
  group by 1
),

nxmty_redemptions_agg as (
  -- Enzyme vault exit (Dec-2026): NXMTY redeemed for ETH and weETH, valued at the actual proceeds
  select
    date_trunc('month', s.evt_block_time) as block_month,
    -1 * sum(
      case
        when s.toAsset = 0xeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee then cast(s.amountOut as double) / 1e18 -- ETH
        when s.toAsset = 0xcd5fe23c85820f7b72d0926fc9b05b43e359b7ee then cast(s.amountOut as double) / 1e18 * w.avg_weeth_eth_price -- weETH
      end
    ) as amount
  from nexusmutual_ethereum.swapoperator_evt_swapped s
    left join daily_weeth_eth_prices w on date_trunc('day', s.evt_block_time) = w.block_date
  where s.evt_block_time >= timestamp '2026-12-01'
    and s.fromAsset = 0x27f23c710dd3d878fe9393d93465fed1302f2ebd -- NXMTY
  group by 1
),

token_flows_agg as (
  -- net units in/out per day valued at that day's price (reUSDe also enters when SafeTracker starts tracking it)
  select
    date_trunc('month', block_date) as block_month,
    sum((weeth_total - weeth_total_prev) * weeth_eth_price) as eth_weeth_flow,
    sum((reusde_total - reusde_total_prev) * reusde_eth_price) as eth_reusde_flow
  from (
    select
      block_date,
      weeth_total,
      lag(weeth_total, 1, 0) over (order by block_date) as weeth_total_prev,
      coalesce(
        avg_weeth_eth_total / nullif(weeth_total, 0),
        lag(avg_weeth_eth_total / nullif(weeth_total, 0), 1) over (order by block_date),
        0
      ) as weeth_eth_price,
      reusde_total,
      lag(reusde_total, 1, 0) over (order by block_date) as reusde_total_prev,
      coalesce(
        avg_reusde_eth_total / nullif(reusde_total, 0),
        lag(avg_reusde_eth_total / nullif(reusde_total, 0), 1) over (order by block_date),
        0
      ) as reusde_eth_price
    from query_4627588 -- Capital Pool - base root
  ) t
  group by 1
),

capital_pool_enriched as (
  select
    cp.block_month,
    -- adjustments: 1st Kiln withdrawal = 181.45, final Kiln withdrawal = 194.7714625
    cp.eth_capital_pool
      - case
          when cp.block_month = timestamp '2024-04-01' then 181.45
          when cp.block_month = timestamp '2025-04-01' then 194.7714625
          else 0
        end
      + coalesce(kr.eth_kiln_rewards, 0)
    as eth_capital_pool,
    cp.eth_capital_pool_prev,
    -- eth backed assets
    cp.eth_steth,
    cp.eth_steth_prev,
    coalesce(s.amount, 0) as eth_steth_sale,
    cp.eth_reth,
    cp.eth_reth_prev,
    coalesce(r.amount, 0) as eth_reth_sale,
    cp.eth_weeth,
    cp.eth_weeth_prev,
    coalesce(tf.eth_weeth_flow, 0) as eth_weeth_flow,
    cp.eth_nxmty
      - case
          when cp.block_month = timestamp '2024-04-01' then 181.45
          when cp.block_month = timestamp '2025-04-01' then 194.7714625
          else 0
        end
      + coalesce(kr.eth_kiln_rewards, 0)
    as eth_nxmty,
    cp.eth_nxmty_prev,
    coalesce(nr.amount, 0) as eth_nxmty_sale,
    cp.eth_aweth,
    cp.eth_aweth_prev,
    coalesce(aave_c.eth_aweth_deposit, 0) as eth_aweth_deposit,
    coalesce(aave_c.eth_aweth_withdraw, 0) as eth_aweth_withdraw,
    cp.eth_debt_usdc,
    cp.eth_debt_usdc_prev,
    coalesce(aave_d.eth_debt_usdc_borrow, 0) as eth_debt_usdc_borrow,
    coalesce(aave_d.eth_debt_usdc_repay, 0) as eth_debt_usdc_repay,
    -- stablecoin denominated assets
    cp.eth_reusde,
    cp.eth_reusde_prev,
    coalesce(tf.eth_reusde_flow, 0) as eth_reusde_flow,
    fx.eth_dai_fx_change,
    fx.eth_usdc_fx_change,
    fx.eth_reusde_fx_change,
    fx.eth_offchain_fx_change,
    fx.eth_debt_usdc_fx_change,
    fx.eth_dai_fx_change + fx.eth_usdc_fx_change + fx.eth_reusde_fx_change + fx.eth_offchain_fx_change + fx.eth_debt_usdc_fx_change as eth_fx_change
  from capital_pool cp
    inner join stables_fx_impact fx on cp.block_month = fx.block_month
    left join aweth_collateral aave_c on cp.block_month = aave_c.block_month
    left join usdc_debt aave_d on cp.block_month = aave_d.block_month
    left join steth_sales_agg s on cp.block_month = s.block_month
    left join reth_sales_agg r on cp.block_month = r.block_month
    left join kiln_rewards kr on cp.block_month = kr.block_month
    left join nxmty_redemptions_agg nr on cp.block_month = nr.block_month
    left join token_flows_agg tf on cp.block_month = tf.block_month
),

investment_returns as (
  select
    block_month,
    eth_capital_pool,
    eth_capital_pool_prev,
    coalesce((eth_capital_pool - eth_capital_pool_prev) / nullif(eth_capital_pool_prev, 0), 0) as eth_capital_pool_pct,
    -- eth investments
    eth_steth,
    eth_steth_prev,
    eth_steth_sale,
    eth_steth - eth_steth_sale - eth_steth_prev as eth_steth_return,
    coalesce((eth_steth - eth_steth_sale - eth_steth_prev) / nullif(eth_steth_prev, 0), 0) as eth_steth_pct,
    coalesce(power(1 + ((eth_steth - eth_steth_sale - eth_steth_prev) / nullif(eth_steth_prev, 0)), 12) - 1, 0) as eth_steth_apy,
    eth_reth,
    eth_reth_prev,
    eth_reth_sale,
    eth_reth - eth_reth_sale - eth_reth_prev as eth_reth_return,
    coalesce((eth_reth - eth_reth_sale - eth_reth_prev) / nullif(eth_reth_prev, 0), 0) as eth_reth_pct,
    coalesce(power(1 + ((eth_reth - eth_reth_sale - eth_reth_prev) / nullif(eth_reth_prev, 0)), 12) - 1, 0) as eth_reth_apy,
    eth_weeth,
    eth_weeth_prev,
    eth_weeth_flow,
    eth_weeth - eth_weeth_flow - eth_weeth_prev as eth_weeth_return,
    coalesce((eth_weeth - eth_weeth_flow - eth_weeth_prev) / nullif(eth_weeth_prev, 0), 0) as eth_weeth_pct,
    coalesce(power(1 + ((eth_weeth - eth_weeth_flow - eth_weeth_prev) / nullif(eth_weeth_prev, 0)), 12) - 1, 0) as eth_weeth_apy,
    eth_nxmty,
    eth_nxmty_prev,
    eth_nxmty_sale,
    (eth_nxmty - eth_nxmty_sale - eth_nxmty_prev) * (1-0.0015) as eth_nxmty_return, -- minus Enzyme fee
    coalesce((eth_nxmty - eth_nxmty_sale - eth_nxmty_prev) / nullif(eth_nxmty_prev, 0), 0) as eth_nxmty_pct,
    coalesce(power(1 + ((eth_nxmty - eth_nxmty_sale - eth_nxmty_prev) / nullif(eth_nxmty_prev, 0)), 12) - 1, 0) as eth_nxmty_apy,
    -- aave positions
    eth_aweth,
    eth_aweth_prev,
    eth_aweth_deposit,
    eth_aweth_withdraw,
    eth_aweth - eth_aweth_deposit - eth_aweth_withdraw - eth_aweth_prev as eth_aweth_return,
    coalesce((eth_aweth - eth_aweth_deposit - eth_aweth_withdraw - eth_aweth_prev) / nullif(eth_aweth_prev, 0), 0) as eth_aweth_pct,
    coalesce(power(1 + ((eth_aweth - eth_aweth_deposit - eth_aweth_withdraw - eth_aweth_prev) / nullif(eth_aweth_prev, 0)), 12) - 1, 0) as eth_aweth_apy,
    eth_debt_usdc,
    eth_debt_usdc_prev,
    eth_debt_usdc_borrow,
    eth_debt_usdc_repay,
    eth_debt_usdc - (eth_debt_usdc_prev + eth_debt_usdc_fx_change + eth_debt_usdc_borrow + eth_debt_usdc_repay) as eth_debt_usdc_return,
    coalesce((eth_debt_usdc - (eth_debt_usdc_prev + eth_debt_usdc_fx_change + eth_debt_usdc_borrow + eth_debt_usdc_repay))
     / nullif(eth_debt_usdc_prev, 0), 0) as eth_debt_usdc_pct,
    coalesce(power(1 + ((eth_debt_usdc - (eth_debt_usdc_prev + eth_debt_usdc_fx_change + eth_debt_usdc_borrow + eth_debt_usdc_repay))
     / nullif(eth_debt_usdc_prev, 0)), 12) - 1, 0) as eth_debt_usdc_apy,
    -- stablecoin denominated investments
    eth_reusde,
    eth_reusde_prev,
    eth_reusde_flow,
    eth_reusde - (eth_reusde_prev + eth_reusde_fx_change + eth_reusde_flow) as eth_reusde_return,
    coalesce((eth_reusde - (eth_reusde_prev + eth_reusde_fx_change + eth_reusde_flow)) / nullif(eth_reusde_prev, 0), 0) as eth_reusde_pct,
    coalesce(power(1 + ((eth_reusde - (eth_reusde_prev + eth_reusde_fx_change + eth_reusde_flow)) / nullif(eth_reusde_prev, 0)), 12) - 1, 0) as eth_reusde_apy,
    -- fx impact
    eth_dai_fx_change,
    eth_usdc_fx_change,
    eth_reusde_fx_change,
    eth_offchain_fx_change,
    eth_debt_usdc_fx_change,
    eth_fx_change
  from capital_pool_enriched
),

investment_returns_ext as (
  select
    block_month,
    -- capital pool total
    eth_capital_pool_prev as eth_capital_pool_start,
    eth_capital_pool as eth_capital_pool_end,
    eth_capital_pool_pct,
    -- individual eth investments
    eth_steth,
    eth_steth_sale,
    eth_steth_return,
    eth_steth_apy,
    eth_reth,
    eth_reth_sale,
    eth_reth_return,
    eth_reth_apy,
    eth_weeth,
    eth_weeth_flow,
    eth_weeth_return,
    eth_weeth_apy,
    eth_nxmty,
    eth_nxmty_sale,
    eth_nxmty_return,
    eth_nxmty_apy,
    eth_reusde,
    eth_reusde_flow,
    eth_reusde_return,
    eth_reusde_apy,
    -- aave positions
    eth_aweth,
    eth_aweth_deposit,
    eth_aweth_withdraw,
    eth_aweth_return,
    eth_aweth_apy,
    eth_debt_usdc,
    eth_debt_usdc_borrow,
    eth_debt_usdc_repay,
    eth_debt_usdc_return,
    eth_debt_usdc_apy,
    eth_aweth_return + eth_debt_usdc_return as eth_aave_net_return,
    coalesce(power(1 + ((eth_aweth_return + eth_debt_usdc_return) / nullif(eth_aweth_prev, 0)), 12) - 1, 0) as eth_aave_net_apy,
    -- total eth investment returns
    eth_steth_return + eth_reth_return + eth_weeth_return + eth_nxmty_return + eth_reusde_return + (eth_aweth_return + eth_debt_usdc_return) as eth_inv_returns,
    coalesce(power(1 + ((eth_steth_return + eth_reth_return + eth_weeth_return + eth_nxmty_return + eth_reusde_return + (eth_aweth_return + eth_debt_usdc_return))
    / nullif(((eth_capital_pool_prev + eth_capital_pool) / 2), 0)), 12) - 1, 0) as eth_inv_apy,
    -- fx impact
    eth_dai_fx_change,
    eth_usdc_fx_change,
    eth_reusde_fx_change,
    eth_offchain_fx_change,
    eth_debt_usdc_fx_change,
    eth_fx_change
  from investment_returns
)

select
  --date_format(block_month, '%Y-%m') as block_month,
  ir.block_month,
  p.eth_usd_price_start,
  p.eth_usd_price_end,
  -- === ETH ===
  -- capital pool total
  ir.eth_capital_pool_start,
  ir.eth_capital_pool_end,
  ir.eth_capital_pool_pct,
  -- individual eth investments
  ir.eth_steth,
  ir.eth_steth_sale,
  ir.eth_steth_return,
  ir.eth_steth_apy,
  ir.eth_reth,
  ir.eth_reth_sale,
  ir.eth_reth_return,
  ir.eth_reth_apy,
  ir.eth_weeth,
  ir.eth_weeth_flow,
  ir.eth_weeth_return,
  ir.eth_weeth_apy,
  ir.eth_nxmty,
  ir.eth_nxmty_sale,
  ir.eth_nxmty_return,
  ir.eth_nxmty_apy,
  ir.eth_reusde,
  ir.eth_reusde_flow,
  ir.eth_reusde_return,
  ir.eth_reusde_apy,
  -- aave positions
  ir.eth_aweth,
  ir.eth_aweth_deposit,
  ir.eth_aweth_withdraw,
  ir.eth_aweth_return,
  ir.eth_aweth_apy,
  ir.eth_debt_usdc,
  ir.eth_debt_usdc_borrow,
  ir.eth_debt_usdc_repay,
  ir.eth_debt_usdc_return,
  ir.eth_debt_usdc_apy,
  ir.eth_aave_net_return,
  ir.eth_aave_net_apy,
  -- total eth investment returns
  ir.eth_inv_returns,
  ir.eth_inv_apy,
  -- fx impact
  ir.eth_dai_fx_change,
  ir.eth_usdc_fx_change,
  ir.eth_reusde_fx_change,
  ir.eth_offchain_fx_change,
  ir.eth_debt_usdc_fx_change,
  ir.eth_fx_change,
  -- === USD ===
  -- capital pool total
  ir.eth_capital_pool_start * p.eth_usd_price_start as usd_capital_pool_start,
  ir.eth_capital_pool_end * p.eth_usd_price_end as usd_capital_pool_end,
  ir.eth_capital_pool_pct as usd_capital_pool_pct,
  -- individual eth investments
  ir.eth_steth * p.eth_usd_price_end as usd_steth,
  ir.eth_steth_sale * p.eth_usd_price_end as usd_steth_sale,
  ir.eth_steth_return * p.eth_usd_price_end as usd_steth_return,
  ir.eth_steth_apy as usd_steth_apy,
  ir.eth_reth * p.eth_usd_price_end as usd_reth,
  ir.eth_reth_sale * p.eth_usd_price_end as usd_reth_sale,
  ir.eth_reth_return * p.eth_usd_price_end as usd_reth_return,
  ir.eth_reth_apy as usd_reth_apy,
  ir.eth_weeth * p.eth_usd_price_end as usd_weeth,
  ir.eth_weeth_flow * p.eth_usd_price_end as usd_weeth_flow,
  ir.eth_weeth_return * p.eth_usd_price_end as usd_weeth_return,
  ir.eth_weeth_apy as usd_weeth_apy,
  ir.eth_nxmty * p.eth_usd_price_end as usd_nxmty,
  ir.eth_nxmty_sale * p.eth_usd_price_end as usd_nxmty_sale,
  ir.eth_nxmty_return * p.eth_usd_price_end as usd_nxmty_return,
  ir.eth_nxmty_apy as usd_nxmty_apy,
  ir.eth_reusde * p.eth_usd_price_end as usd_reusde,
  ir.eth_reusde_flow * p.eth_usd_price_end as usd_reusde_flow,
  ir.eth_reusde_return * p.eth_usd_price_end as usd_reusde_return,
  ir.eth_reusde_apy as usd_reusde_apy,
  -- aave positions
  ir.eth_aweth * p.eth_usd_price_end as usd_aweth,
  ir.eth_aweth_deposit * p.eth_usd_price_end as usd_aweth_deposit,
  ir.eth_aweth_withdraw * p.eth_usd_price_end as usd_aweth_withdraw,
  ir.eth_aweth_return * p.eth_usd_price_end as usd_aweth_return,
  ir.eth_aweth_apy as usd_aweth_apy,
  ir.eth_debt_usdc * p.eth_usd_price_end as usd_debt_usdc,
  ir.eth_debt_usdc_borrow * p.eth_usd_price_end as usd_debt_usdc_borrow,
  ir.eth_debt_usdc_repay * p.eth_usd_price_end as usd_debt_usdc_repay,
  ir.eth_debt_usdc_return * p.eth_usd_price_end as usd_debt_usdc_return,
  ir.eth_debt_usdc_apy as usd_debt_usdc_apy,
  ir.eth_aave_net_return * p.eth_usd_price_end as usd_aave_net_return,
  ir.eth_aave_net_apy as usd_aave_net_apy,
  -- total eth investment returns
  ir.eth_inv_returns * p.eth_usd_price_end as usd_inv_returns,
  ir.eth_inv_apy as usd_inv_apy,
  -- fx impact
  ir.eth_dai_fx_change * p.eth_usd_price_end as usd_dai_fx_change,
  ir.eth_usdc_fx_change * p.eth_usd_price_end as usd_usdc_fx_change,
  ir.eth_reusde_fx_change * p.eth_usd_price_end as usd_reusde_fx_change,
  ir.eth_offchain_fx_change * p.eth_usd_price_end as usd_offchain_fx_change,
  ir.eth_debt_usdc_fx_change * p.eth_usd_price_end as usd_debt_usdc_fx_change,
  ir.eth_fx_change * p.eth_usd_price_end as usd_fx_change
from investment_returns_ext ir
  inner join prices_start_end p on ir.block_month = p.block_month
order by 1 desc
