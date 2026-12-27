# Presentation Evidence

Genuine screenshots used in `docs/INT312_ETP_Clickstream_Presentation.pptx`.

* **Captured:** 27 Dec 2026, 01:33–01:34 IST (2026-12-26 20:03–20:04 UTC).
* **Tool:** headless Google Chrome, driven by `docs/tools/capture_presentation_evidence.py`.
* **What was captured:** the live services on this laptop:
  * HDFS NameNode `:9870`
  * YARN ResourceManager `:8088`
  * MapReduce JobHistory `:19888`
  * Streamlit dashboard `:8512`
* **Hadoop run shown:** primary run `20261225T110920Z`, executed 25 Dec 2026, 16:39–16:40 IST. YARN applications are `application_1798196380245_0003` … `_0006`. The YARN and JobHistory pages also list the reproducibility run (`_0015` … `_0018`).

| Folder | Content |
|---|---|
| `originals/` | Full-page captures (E = Hadoop web UIs, D = dashboard) |
| `crops/` | Tight crops taken from the same live pages by element position, used on the slides |
| `index.json` | For every image: file, URL, capture time and what it proves |

## Rules followed

* Nothing was drawn, retouched or re-typed. No number in any image was changed. No AI image generation was used.
* Crops cover only contiguous columns and rows of the real page. Some pages were captured in a narrower browser window so that table text is larger relative to the crop. The page's own search box was used to filter the YARN and JobHistory lists to "INT312".
* In the HDFS file-browser previews, the text box was made taller (150 px → 360 px) so that more real output lines are visible. Its content was not changed.
* No terminal-window screenshots were taken. macOS screen capture now works, but the desktop was in active use, so no windows were opened on it. Terminal output from the run is preserved as text in `evidence/execution/`.

## Optional terminal screenshots (for the student)

1. Open Terminal in the project folder and run `source scripts/env.sh`.
2. Run, one at a time:
   * `java -version; hadoop version | head -1; jps`
   * `hdfs dfs -ls -h /user/vvsiscold/int312-clickstream/input`
   * `yarn application -list -appStates FINISHED | grep INT312`
3. Press ⌘⇧4, then Space, then click the Terminal window. Save the files to `presentation_evidence/terminal/`.
