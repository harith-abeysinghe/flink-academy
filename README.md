# Flink Academy

**Live site: https://harith-abeysinghe.github.io/flink-academy/**

A free, interactive course on Apache Flink, and on running Apache Beam pipelines on Flink. It has 16 levels that unlock one by one, animated step-by-step diagrams, quizzes, a Pipeline Lab that simulates a Flink cluster and draws the job graph like the real dashboard, lab challenges, a config explorer, a TaskManager memory calculator, a clickable Web UI tour and a references page.

![A Level 2 lesson with an animated diagram of what happens inside a Flink cluster when a job is submitted](docs/screenshot.jpg)

## Who it is for

* Developers and data engineers who are new to Flink and want to understand it, not only copy examples.
* People who run Beam pipelines on Flink and need to read the Flink dashboard.
* Anyone who has to explain or fix backpressure, checkpoints, watermarks or slow jobs.

It helps if you can read simple Java. You do not need to install anything or create an account. Your progress is saved only in your own browser; use **Progress → Export** to back it up. A computer screen works best. On a phone, open the side menu with the **Menu** button at the top.

## Found a mistake?

Please [open an issue](https://github.com/harith-abeysinghe/flink-academy/issues/new). Say which level or page it is on, what it says now, and what you think is correct. A link to the Flink or Beam documentation helps a lot. (You need a free GitHub account for this.)

## Run it on your own computer

* **Windows:** double-click `start.bat`. It starts a small Python server and opens http://127.0.0.1:8765
* **Any OS:** `python main.py`
* **No Python?** Open `web/index.html` directly. Everything works, but progress is saved only in that browser.

The server needs Python 3.6 or newer and only the standard library (no pip installs). Progress is saved to `data/progress.json`, and resetting from the app keeps a `.bak.json` backup.

## Settings

Edit `.env` (copy it from `.env.example`) to change the port or turn off auto-opening the browser.

## Optional real cluster

`real-cluster/docker-compose.yml` starts Flink 1.20 at http://localhost:8081. Exercises are in the app under **Real cluster lab**.

## Structure

```
main.py                 entry point
config/settings.py      .env -> typed settings
models/progress.py      progress document
services/               HTTP server, JSON persistence, browser launcher
utils/env_loader.py     stdlib .env parser
web/                    the single-page app (no build step, no internet needed)
  js/content/l01..l16   lessons + quizzes
  js/sim/               Flink job simulator (chaining, ship strategies, slots, backpressure)
  js/widgets/           interactive lesson widgets
  js/diagrams/          animated SVG lesson diagrams (play / step / replay)
real-cluster/           docker-compose for a real Flink cluster
```

Changes to `web/` on `main` are published to the live site by `.github/workflows/pages.yml`. Only that folder is published.

## Licence

* **Lessons:** the lesson and quiz text, the diagrams and the screenshot are under [CC BY 4.0](LICENSE-CC-BY-4.0). You may share and change them, also commercially, if you credit Harith Abeysinghe, link to this repository and the licence, and say what you changed. They are in `web/js/content/`, `web/js/diagrams/d-*.js`, `real-cluster/cluster-diagram.svg` and `docs/`.
* **Code:** everything else, including the code examples inside the lessons, is under the [MIT licence](LICENSE).

## Trademarks

This is an independent project. It is not affiliated with or endorsed by the Apache Software Foundation. Apache Flink, Flink, Apache Beam and Beam are trademarks of the Apache Software Foundation.
