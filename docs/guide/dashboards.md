# Dashboards

A dashboard is a page of panels (maps, charts, tables, numbers) over the results of a project's
evaluations. Each panel shows the latest succeeded run of the evaluation it reads, so a dashboard
stays current as runs land. Dashboards are made and viewed in the TEEHR web app, under a project's
Dashboards; the web app's editor works on the grid or as YAML.

From the command line, a dashboard is its spec: a YAML (or JSON) file you can keep in git, copy
between projects, or edit by hand.

```
teehr dashboards list -p my_project                     # name, title, version, evaluations
teehr dashboards show skill -p my_project               # the spec, and the run each evaluation shows
teehr dashboards show skill -p my_project > skill.yaml  # just the spec goes to the file
teehr dashboards save skill skill.yaml -p my_project    # needs the write role
teehr dashboards delete skill -p my_project             # its evaluations and runs stay
```

**Saving checks the spec first**, and lists every problem: the spec's own, and any evaluation or
pinned run it names that isn't in the project. Nothing is saved until it checks out.

**Versions:** each save that changes what the dashboard means makes a new version; saving a spec
that means the same (reformatted, keys reordered) keeps the version.

**Copying a dashboard to another project:** `show` it from one, change the evaluation names if
they differ, and `save` it to the other.

`show` prints each evaluation the dashboard reads with the run it shows. "No succeeded run yet"
means that evaluation's panels are empty until a run succeeds; a run older than the evaluation's
latest version means the latest version hasn't run yet.

Comments in a YAML spec aren't kept: dashboards are stored as JSON.
