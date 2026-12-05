# Recipes

Replace `smart_meter` in the entity IDs with your meter's and `<meter id lowercased>` with your Zählpunkt in lower case. The data lags a day, so none of this warns you before a peak. The screenshots show a made-up meter.

## Energy dashboard

<p align="center">
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/energy-dark.png">
  <img alt="Energy dashboard with a month of daily consumption" src="images/energy-light.png">
</picture>
</p>

**Settings > Dashboards > Energy > Grid consumption**: add the meter's statistic, then run the backfill once. Today stays empty until the portal publishes it. Home Assistant 2026.12 takes no fixed price for an imported statistic, so there are no costs.

## Peak demand dashboard

<p align="center">
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/dashboard-dark.png">
  <img alt="Peak demand dashboard" src="images/dashboard-light.png">
</picture>
</p>

Run the backfill with `statistic: demand` once for the history.

```yaml
title: Peak demand
path: peak
type: sections
max_columns: 2
sections:
  - type: grid
    cards:
      - type: heading
        heading: This month
      - type: tile
        entity: sensor.smart_meter_monthly_peak_demand
        name: Monthly peak demand
      - type: tile
        entity: sensor.smart_meter_monthly_peak_demand_time
        name: Measured
      - type: statistics-graph
        title: Daily peak, last 31 days
        chart_type: bar
        period: day
        days_to_show: 31
        stat_types:
          - max
        entities:
          - entity: netz_noe_smartmeter:<meter id lowercased>_demand
            name: Peak
      - type: statistics-graph
        title: Demand, last 7 days
        chart_type: line
        period: hour
        days_to_show: 7
        stat_types:
          - mean
          - max
        entities:
          - entity: netz_noe_smartmeter:<meter id lowercased>_demand
            name: Demand
  - type: grid
    cards:
      - type: heading
        heading: History
      - type: statistics-graph
        title: Monthly peak
        chart_type: bar
        period: month
        days_to_show: 365
        stat_types:
          - max
        entities:
          - entity: netz_noe_smartmeter:<meter id lowercased>_demand
            name: Peak
      - type: statistics-graph
        title: Monthly consumption
        chart_type: bar
        period: month
        days_to_show: 365
        stat_types:
          - change
        entities:
          - entity: netz_noe_smartmeter:<meter id lowercased>
            name: Consumption
```

## Notify on a new monthly peak

`for` waits until the time sensor has updated too.

```yaml
alias: New monthly peak demand
triggers:
  - trigger: state
    entity_id: sensor.smart_meter_monthly_peak_demand
    for: "00:00:05"
conditions:
  - condition: template
    value_template: >
      {{ trigger.from_state.state | is_number and trigger.to_state.state | is_number
         and trigger.to_state.state | float > trigger.from_state.state | float }}
actions:
  - action: persistent_notification.create
    data:
      title: New monthly peak demand
      message: >
        {{ trigger.to_state.state }} kW at
        {{ as_timestamp(states('sensor.smart_meter_monthly_peak_demand_time')) | timestamp_custom('%d.%m. %H:%M') }}
```

## Table of the monthly peaks

Each month's peak of the last two years, to check against a bill: monthly or yearly, whenever it arrives. Reads the demand statistic, so it doesn't ask the portal and needs the [backfill](../README.md#backfill) with `statistic: demand` once. Run it as an admin user.

<p align="center">
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/peak-table-dark.png">
  <img alt="Notification with a table of monthly peaks" src="images/peak-table-light.png">
</picture>
</p>

```yaml
alias: Monthly peaks
sequence:
  - action: recorder.get_statistics
    data:
      statistic_ids:
        - netz_noe_smartmeter:<meter id lowercased>_demand
      start_time: "{{ today_at().replace(year=now().year - 2, day=1) }}"
      period: month
      types:
        - max
    response_variable: result
  - action: persistent_notification.create
    data:
      notification_id: monthly_peaks
      title: Monthly peak demand
      message: |
        | Month | Peak |
        |:--|--:|
        {% for month in result.statistics.values() | first | default([]) -%}
        | {{ as_local(as_datetime(month.start)).strftime('%Y-%m') }} | {{ month.max | round(3) }} kW |
        {% else -%}
        | No data | Run the backfill with `statistic: demand` |
        {% endfor %}
```

The last row is this month so far. A month without data has no row. The values are measured, not billed; for the exact 15-minute slot, use `get_peak_demand`.

## Adding a recipe

1. Add the YAML here, with `sensor.smart_meter_…` and `netz_noe_smartmeter:<meter id lowercased>` as placeholders.
2. `mise exec -- uv run pytest tests/test_docs.py` runs it.
3. For a screenshot, add a `Page` in `demo/screenshots.py` and run `mise run screenshots` (Docker, [agent-browser](https://github.com/vercel-labs/agent-browser)).
