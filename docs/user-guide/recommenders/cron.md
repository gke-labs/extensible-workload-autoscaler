# Cron recommender

The `cron` recommender emits horizontal scaling recommendations during specific
time schedules.

Time schedules are given by [crontab expressions].

## Details

### Input metric

None

### Parameters

| Parameter | Required | Description |
| :--- | :--- | :--- |
| `start` | Yes | The schedule start time. |
| `end` | Yes | The schedule end time. |
| `timezone` | No | The IANA time zone used to evaluate the `start` and `end` times. To avoid ambiguities caused by daylight saving time (DST), use a time zone that does not observe DST. Defaults to `UTC`. |
| `replicas` | Yes | The horizontal scaling recommendation. It is applied during periods of time included between the `start` and `end` schedules. |

## Example

This example applies a recommendation of 10 replicas Monday to Friday,
8am to 5pm.

```yaml
scaling:
  - recommender: cron
    name: office_hours
    params:
      start: "0 8 * * 1-5"
      end: "0 17 * * 1-5"
      timezone: "UTC"
      replicas: "10"
```


<!-- References -->

[crontab expressions]: https://en.wikipedia.org/wiki/Cron
