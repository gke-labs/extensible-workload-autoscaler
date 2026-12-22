# How to contribute

We'd love to accept your patches and contributions to this project.

## Before you begin

### Sign our Contributor License Agreement

Contributions to this project must be accompanied by a
[Contributor License Agreement] (CLA).
You (or your employer) retain the copyright to your contribution; this simply
gives us permission to use and redistribute your contributions as part of the
project.

If you or your current employer have already signed the Google CLA (even if it
was for a different project), you probably don't need to do it again.

Visit <https://cla.developers.google.com/> to see your current agreements or to
sign a new one.

### Review our community guidelines

This project follows [Google's Open Source Community Guidelines].

## Contribution process

### Code reviews

All submissions, including submissions by project members, require review. We
use GitHub pull requests for this purpose. Consult [GitHub Help] for more
information on using pull requests.

Keep pull requests focused: avoid mixing refactors (no behavior change),
behavior changes, and unrelated cleanups in the same pull request. Write
self-contained commit messages that explain *what* changed and *why*, since
GitHub does not copy pull request descriptions into `main`.

### Contributing metric providers and recommenders

xAS is _extensible_, allowing anyone to write new _metric providers_ (collecting
metrics from new data sources) and _autoscaling recommenders_ (enabling new
autoscaling logic).

Such contributed _metric providers_ and _recommenders_ are held in the
`contrib/` folder.

Those must not use internal xAS libraries, and only rely on xAS public APIs.
In a nutshell, they should thus rely only on content from the `api/` and `pkg/`
folders.

Contributed recommenders should follow the applicable recommendations of core
xAS recommenders listed in the
[recommender best practices](/docs/design/recommenders/best-practices.md).


<!-- References -->

[Contributor License Agreement]: https://cla.developers.google.com/about
[Google's Open Source Community Guidelines]: https://opensource.google/conduct/
[GitHub Help]: https://help.github.com/articles/about-pull-requests/
[recommender best practices]: /docs/design/recommenders/best-practices.md
