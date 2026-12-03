# Opening Bell · Streamlit

The Opening Bell dashboard with liquid-glass styling, hosted as a Streamlit app. Its original scanner, paper trading, Catch-Up, fees, journal, performance charts, Trade Lab and data-provider code are included.

## Run locally

Use Python 3.10 or newer.

```bash
python3 -m pip install -r requirements.txt
python3 -m streamlit run streamlit_app.py
```

Open the address shown by Streamlit and verify your token in Market Feed.

## Deploy from GitHub

Place the contents of this folder at the repository root, including `.streamlit/config.toml`. In Streamlit Community Cloud, set the entry point to `streamlit_app.py`. Use a private app because this dashboard is designed as a single-user desk and uses one shared server-side journal. Enter your token through Market Feed. The app keeps it in server memory.

The default journal is `data/journal.json`, which is excluded from source control. To reuse an existing local journal, copy it into that location before starting, or set `OPENING_BELL_DATA` to its path and run just one server against that file. Keep a backup if your hosting service replaces its filesystem.

## Compare scanner groups

In **Performance**, choose a completed date and click **Run comparison**. Saved replay results appear when you select their date. Comparison replays feed the summary graph and table while the paper journal retains the trades it recorded.
