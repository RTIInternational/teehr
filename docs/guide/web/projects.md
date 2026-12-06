# Projects and members

A project is a shared workspace: its own datasets, evaluations, runs and dashboards, and the
people who can use them.

## The projects list

**Projects** lists your projects, plus the shared `public` and `platform` projects that
everyone can read. The system projects come first, then the rest by name. For each project you
see its **Name** (the display name, with the project's name under it), **Description**,
**Your role**, **Kind** (`tenant` or `system`), **Status** and when it was **Created**.

Platform viewers (an account role given by the platform) see every project. In a project
they aren't a member of, they see only its **Overview**, the list of its datasets and its
**Members**; its data, evaluations and runs are for members.

Click a project to open it. Inside a project, the box at the top of the sidebar shows the
project you're in; click it to switch to another project, or choose **All projects** to come
back to the list.

## Creating a project

If your account is allowed to create projects, **Projects** shows a **New project** button.
(Who can is set by the platform; if you don't see the button, ask a platform admin.) It asks
for:

| Field | Notes |
| --- | --- |
| **Name** | Required. Lower case letters, digits and `_`, starting with a letter, up to 60 characters. It names the project in URLs and in the data catalog, and **can't be changed later**. |
| **Display name** | Optional. What the list and the project's pages show instead of the name. |
| **Description** | Optional. A line or two on what the project is for. |

Click **Create project**. You become its admin, and TEEHR Cloud sets up the project's storage
and access. Until that finishes, the project's **Overview** says it's being set up. If set-up
fails, the Overview says why, and an admin can click **Try again**.

## Inside a project

The sidebar lists the project's sections. You see only the ones your role can use.

| Section | What it's for | Shown to |
| --- | --- | --- |
| **Overview** | The project at a glance: counts of datasets, evaluations and runs, recent runs, and its evaluations with each one's last run. Writers also get **New evaluation** and **Upload data** buttons, and every project but `public` has **Browse public data**. | read and up |
| **Data** | The project's datasets. See [Uploading data](uploads.md). | read and up |
| **Uploads** | Loading your own files. See [Uploading data](uploads.md). | write and up |
| **Evaluations** | Saved evaluation specs. See [Evaluations and runs](evaluations.md). | read and up |
| **Runs** | Every run of every evaluation. | read and up |
| **Dashboards** | Saved views of results. See [Dashboards](dashboards.md). | read and up |
| **Members** | Who's in the project, and their roles. | read and up (not in system projects) |
| **Settings** | The project's details, and deleting it. | admin (not in system projects) |

**Collapse** at the bottom of the sidebar shrinks it to icons; your browser remembers the
choice.

## Roles

Each member has one role:

| Role | Can |
| --- | --- |
| **read** | Browse the project's data, evaluations, runs, results and dashboards. |
| **write** | Also upload data, create and edit evaluations, run them (and cancel runs), and create, edit and delete dashboards. |
| **admin** | Also manage members, edit the project's settings, delete datasets and evaluations, and delete the project. |

A changed role applies from the member's next sign-in.

## Members

**Members** lists each member with their **Role** and when they were **Added** (and by whom).
Everyone in the project can see the list.

If you're an admin:

- **Add a member:** type their username under **Add a member by username**, choose a **Role**,
  and click **Add**.
- **Change a role:** pick a new role from the member's **Role** menu. It saves straight away.
- **Remove a member:** click **Remove** on their row and confirm.

Anyone can leave a project: click **Leave** on your own row and confirm. You lose access to the
project straight away. A project always keeps an admin, so the last admin can't leave or be
removed; the page shows the error if you try.

## Settings

**Settings** (admins only) has two parts.

The top form edits the project's **Display name** and **Description**; click **Save**. The
**Name** is shown but can't be changed.

The **Danger zone** deletes the project and its access roles. You must delete the project's
datasets first (on each dataset's page in **Data**); the delete is refused while any remain.
Type the project's name in **Project name** to enable **Delete project**.

## System projects

`public` and `platform` are system projects. Every signed-in user can read them, and only
platform admins manage them, so they have no **Members** or **Settings** pages. You can't upload
to them or run evaluations in them; instead, read their data from your own project's
evaluations as `public.<name>`, for example `public.usgs_inst_streamflow`.
