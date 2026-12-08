# External contributions

xAS is _extensible_, allowing anyone to write new _metric providers_ (collecting
metrics from new data sources) and _autoscaling recommenders_ (enabling new
autoscaling logic).

The `/contrib` folder contains such contributed _metric providers_ and
_recommenders_.

Those are not part of core xAS, and thus must not rely on libraries from the
`internal/` folder.
