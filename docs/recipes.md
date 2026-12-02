# Recipes

Examples for the Energy dashboard and the peak demand features. Replace `smart_meter` in the entity IDs with your meter's name and `<meter id lowercased>` with your Zählpunkt in lower case, as **Developer Tools > Statistics** lists the statistic.

The portal publishes a day only after it has ended, so all of this looks back. To be warned before you cause a peak, you need a power sensor that reads the meter live.

The screenshots come from a made-up meter (`demo/`, see [Screenshots](#screenshots)).

## Energy dashboard

<p align="center">
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/energy-dark.png">
  <img alt="Energy dashboard with a month of daily consumption" src="images/energy-light.png">
</picture>
</p>

Under **Settings > Dashboards > Energy**, add the meter's statistic (`<entry title>`, `netz_noe_smartmeter:<meter id lowercased>`) under **Grid consumption**. Run the backfill action once to fill the history.

Today stays empty until tomorrow, when the portal publishes it: pick yesterday, a week or a month in the date picker. Home Assistant doesn't take a price for an imported statistic like this one, so the dashboard shows no costs.

## Peak demand dashboard

<p align="center">
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/dashboard-dark.png">
  <img alt="Peak demand dashboard" src="images/dashboard-light.png">
</picture>
</p>

A dashboard view with this month's peak, the daily peaks of the last 31 days, the hourly demand of the last week, and the monthly peaks and consumption of the last year. Run the backfill action with `statistic: demand` once to fill the history.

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

The sensor rises when a newly published day beats the month's peak so far. The time sensor changes in the same update, right after it, so the trigger waits until the peak has held for a few seconds.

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

## Table of the last year's monthly peaks

A script that asks the portal for each month's peak and its exact slot, and posts them as a notification. It takes about a minute.

<p align="center">
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/peak-table-dark.png">
  <img alt="Notification with a table of monthly peaks" src="images/peak-table-light.png">
</picture>
</p>

```yaml
alias: Monthly peaks of the last year
sequence:
  - action: netz_noe_smartmeter.get_peak_demand
    data:
      start: "{{ (now() - timedelta(days=365)).date() }}"
      period: month
    response_variable: result
  - action: persistent_notification.create
    data:
      title: Monthly peak demand
      message: |
        | Month | Peak | When |
        |:--|--:|:--|
        {% for peak in result.peaks -%}
        | {{ peak.period[:7] }} | {{ peak.demand }} kW | {{ as_timestamp(peak.time) | timestamp_custom('%d.%m. %H:%M') }} |
        {% endfor %}
```

## Screenshots

Every YAML block on this page and in the README runs in the tests (`tests/test_docs.py`), against the integration with a simulated portal: the actions are called, the automation gets a new peak, the script posts its table and the dashboard's statistics have the values it plots. An example that stops working fails the build.

`demo/screenshots.py` takes the screenshots in `docs/images/` from a Home Assistant in Docker whose portal is `demo/demo_portal.py`: a made-up family of three or four with electric cooking, about 4,000 kWh a year, no EV. The dashboard and the script in the screenshots are the YAML from this page.

```sh
mise exec -- uv run python demo/screenshots.py
```

It needs Docker and [agent-browser](https://github.com/vercel-labs/agent-browser), and starts the `demo` service of `docker-compose.yml` on port 8126 with an empty configuration each time.
