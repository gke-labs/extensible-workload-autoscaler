# Cron recommender

The `cron` recommender emits horizontal scaling recommendations during specific
time schedules.

It can for example be used to increase a Deployment's number of replicas
during peak periods.

Time schedules are given by [crontab expressions].

## Details

### Input metric

None

### Parameters

| Parameter | Required | Description |
| :--- | :--- | :--- |
| `start` | Yes | The schedule start time. |
| `end` | Yes | The schedule end time. |
| `timezone` | No | The IANA time zone used to evaluate the `start` and `end` times. To avoid ambiguities caused by daylight saving time (DST), use a time zone that does not observe DST. Defaults to UTC. |
| `replicas` | Yes | The horizontal scaling recommendation. It is applied during periods of time included between the `start` and `end` schedules. |
| `offScheduleReplicas` | No | The horizontal scaling recommendation when the schedule is not active. Defaults to 0. |

## Example

This example applies a recommendation of 10 replicas Monday to Friday,
8am to 5pm. Outside of these periods, it sets the replicas to 2.

```yaml
scaling:
  - recommender: cron
    name: office_hours
    params:
      start: "0 8 * * 1-5"
      end: "0 17 * * 1-5"
      timezone: "UTC"
      replicas: "10"
      offScheduleReplicas: "2"
```


<!-- References -->

[crontab expressions]: https://en.wikipedia.org/wiki/Cron
