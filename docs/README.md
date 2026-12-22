# xAS documentation

This folder contains the xAS documentation.

## Folder structure

1. `**/assets/`: Non-textual files (e.g. images).
1. `design/`: Design documents. Those are a technical description of the
    codebase, as well as the definition of technical concepts.
1. `developer-guide/`: Documents useful to developers or agents willing to add
    to the codebase. They contain rules that apply to the whole codebase, such
    as a description of the coding style.
1. `user-guide/`: A guide describing how to use xAS as an end-user.

## Writing rules

Textual documentation is written in Markdown with the [Markdown GitHub syntax],
and a soft limit of 80 chars per line. Titles are not capitalized.

In general, for references that come up multiple times or that refer to long
URLS, favor [reference-style links]. Add the references at the end of the
document, after a `<!-- References -->` section preceded by 2 blank lines.

Since they are read by developers, documents are kept short and to the point.

_Kubernetes_ is not abbreviated to _K8s_. _Pods_ is capitalized (_container_
isn't).

Kubernetes kinds such as DaemonSet and Deployment are written as they'd appear
in a CR definition. They are not enclosed in backticks, but field names such
as `name` or `metadata` are.


<!-- References -->

[Markdown GitHub syntax]: https://docs.github.com/en/get-started/writing-on-github/getting-started-with-writing-and-formatting-on-github

[reference-style links]: https://www.markdownguide.org/basic-syntax/#reference-style-links
