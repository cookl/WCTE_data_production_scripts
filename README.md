# WCTE data production helper scripts 

- **`generate_merge_status.py`**
  Makes a json for each of the runs, checking log files for processing errors, summarising beam information from output files and checking if the run is ready to be merged. 

- **`generate_html_report.py`**
  Parses the `merge_status.json` file and generates front-end HTML tables grouped by physics configurations (Tagged Gamma, Charged Particle, etc) and categorized by momentum.

- **`generate_merge_batch_submission.py`**
  Reads `merge_status.json` to identify runs that successfully completed all pipeline steps and can be merged into an output file. It writes the `submit_merge.sub` HTCondor array. Built-in logic checks the timestamps of all constituent pipeline `.root` files to selectively queue only the runs whose source data is newer than their existing merged outputs.

- **`batch_merge.sh`**
  The executable bash wrapper run by the HTCondor worker nodes. Sets up the environment and passes arguments to the compiled `cpp_merger/merge_production` binary.


## Operational Workflow

If you rerun sections of the upstream pipeline (e.g. beam scripts):
1. Run `generate_merge_status.py` to regenerate the `merge_status.json` and ingest any newly generated pipeline components/logs.
2. Run `generate_merge_batch_submission.py` to generate an updated `.sub` file queueing only the runs containing updated data.
3. `condor_submit submit_merge.sub` to finalize merging.
4. Run `generate_html_report.py` to sync the updated JSON to the web tables.
