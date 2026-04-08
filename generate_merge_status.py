#!/usr/bin/env python3
"""
generate_merge_status.py

Generates a JSON file mapping run_number -> { ready_to_merge, problems, data_quality, beam_metrics }
This summarizes the state of the pipeline and tells the C++ merger script which runs are ready.
Standalone version (does not depend on check_production_status.py).
"""

import os
import glob
import json
import argparse
import re
from pathlib import Path
import sys

# Add the parent directory to sys.path to import analysis_tools
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
from analysis_tools.production_utils import get_run_info

# ── Configuration & Constants ─────────────────────────────────────────────────
JSON_PATH   = "/eos/experiment/wcte/configuration/run_info/google_sheet_beam_data.json"
RAW_DIR     = "/eos/experiment/wcte/data/2025_commissioning/offline_data_vme_match/"
LOGS_DIRS = [
    "/afs/cern.ch/user/l/lcook/analysis_tools/scripts/batchScripts/logs_full_pipeline/",
    "/afs/cern.ch/user/l/lcook/analysis_tools/scripts/batchScripts/logs_pipeline/"
]
BEAM_RERUN_LOGS_DIR = "/afs/cern.ch/user/l/lcook/analysis_tools/scripts/batchScripts/logs_beam_rerun/"
OUTPUT_BASE = "/eos/experiment/wcte/data/2025_commissioning/processed_offline_data/production_v1_0/"
MIN_RUN     = 1354
SLOW_CONTROL_SUMMARY = "/eos/experiment/wcte/configuration/slow_control_summary/all_run_list_v7.json"
TOOLDAQ_CONFIG = "/eos/experiment/wcte/configuration/tooldaq_run_configs/configurations.json"

ACCEPTED_STATUSES = {"complete, good", "complete, errors", "complete"}

# Regex patterns to detect step completions in the log
STEP_COMPLETE_RE = {
    "wf":        re.compile(r"\*\*\* (Hardware|Self) trigger waveform processing script complete \*\*\*"),
    "calibrate": re.compile(r"\*\*\* Calibrate hits script complete \*\*\*"),
    "dq":        re.compile(r"\*\*\* (Hardware|Self) trigger DQ flags script complete \*\*\*"),
    "beam":      re.compile(r"Saved output file to .*/beam_data/"),
    "t5":        re.compile(r"\[T5 ANALYSIS\] Running T5 analysis for run"),
}

# Regex patterns to detect step failures
STEP_ERROR_RE = {
    "wf":        re.compile(r"\[ERROR\].*(waveform|Pipeline step failed)", re.IGNORECASE),
    "calibrate": re.compile(r"\[ERROR\].*[Cc]alibrat"),
    "dq":        re.compile(r"\[ERROR\].*(DQ|Pipeline step failed)", re.IGNORECASE),
    "beam":      re.compile(r"\[ERROR\] Beam analysis failed"),
    "t5":        re.compile(r"\[ERROR\] T5 analysis failed"),
}

PIPELINE_DONE_RE = re.compile(r"\*\*\* Pipeline complete for run")
PIPELINE_FAIL_RE = re.compile(r"\[ERROR\] Pipeline step failed")
T5_NO_EXE_RE     = re.compile(r"\[ERROR\] T5 executable not found")

# ── Helpers ───────────────────────────────────────────────────────────────────

def output_files_for_stem(stem, run_dir, trigger_type="hw"):
    """Return expected output file paths for a single input file stem."""
    wf_dir   = os.path.join(run_dir, "processed_waveforms")
    cal_dir  = os.path.join(run_dir, "calibrated_hits")
    dq_dir   = os.path.join(run_dir, "dq_flags")
    beam_dir = os.path.join(run_dir, "beam_data")
    t5_dir   = os.path.join(run_dir, "t5_analysis")

    if trigger_type == "hw":
        wf_file  = os.path.join(wf_dir,  f"{stem}_processed_waveforms.root")
        cal_file = os.path.join(cal_dir, f"{stem}_processed_waveforms_calibrated_hits.root")
        dq_file  = os.path.join(dq_dir,  f"{stem}_hw_trigger_dq_flags.root")
        t5_file  = os.path.join(t5_dir,  f"{stem}_processed_waveforms_T5.root")
    else:
        wf_file  = None
        cal_file = os.path.join(cal_dir, f"{stem}_calibrated_hits.root")
        dq_file  = os.path.join(dq_dir,  f"{stem}_self_trigger_dq_flags.root")
        t5_file  = os.path.join(t5_dir,  f"{stem}_T5.root")

    beam_file = os.path.join(beam_dir, f"{stem}_beam_analysis.root")

    return {"wf": wf_file, "calibrate": cal_file, "dq": dq_file,
            "beam": beam_file, "t5": t5_file}

def parse_log(log_path):
    """Parse a pipeline .out log, returning a status dict."""
    try:
        text = Path(log_path).read_text(errors="replace")
    except Exception as e:
        return {"read_error": str(e)}

    steps = {}
    for step, complete_re in STEP_COMPLETE_RE.items():
        completed = bool(complete_re.search(text))
        errored   = bool(STEP_ERROR_RE[step].search(text))
        steps[step] = "failed" if errored else ("ok" if completed else "not_run")

    if T5_NO_EXE_RE.search(text):
        steps["t5"] = "no_exe"

    return {
        "pipeline_complete":    bool(PIPELINE_DONE_RE.search(text)),
        "pipeline_step_failed": bool(PIPELINE_FAIL_RE.search(text)),
        "steps":                steps,
    }

# ── Main Generator Logic ──────────────────────────────────────────────────────

def main():
    parser = argparse.ArgumentParser(description="Generate Merge Status JSON")
    parser.add_argument("--logs-dirs", nargs="+", default=LOGS_DIRS, help="Directories to search for pipeline logs")
    parser.add_argument("--output-base", default=OUTPUT_BASE)
    parser.add_argument("--json-output", default="merge_status.json",
                        help="Path to save the JSON status file")
    args = parser.parse_args()

    with open(JSON_PATH) as f:
        all_runs = json.load(f)

    with open(SLOW_CONTROL_SUMMARY, "r") as f:
        slow_control_data = json.load(f)

    with open(TOOLDAQ_CONFIG, "r") as f:
        tooldaq_config_data = json.load(f)

    json_out = {}

    all_run_counter =0 
    no_problem_counter =0
    failed_production_counter =0
    dq_problem_counter = 0 

    for run in all_runs:
        run_no_str = run.get("run_number", "").strip()
        print("On run",run_no_str)

        if not run_no_str:
            continue
        try:
            run_no = int(run_no_str)
        except ValueError:
            continue

        if run_no <= MIN_RUN:
            continue

        status_str = run.get("status", "").strip().lower()
        
        accepted = {s.lower() for s in ACCEPTED_STATUSES}
        if status_str not in accepted:
            continue
        
        all_run_counter+=1

        problems = []
        data_quality = {}
        beam_metrics = {
            "run_momentum": None,
            "extracted_beam_momentum": None,
            "n_electrons": 0,
            "n_muons": 0,
            "n_pions": 0,
            "n_protons": 0,
            "ACT_n_eveto": None,
            "act_n_tagger": None
        }

        # 1. Missing Raw Data Check
        vme_pattern = os.path.join(RAW_DIR, f"WCTE_offline_R{run_no}S0_VME_matched*.root")
        vme_files = sorted(glob.glob(vme_pattern))
        has_matched_file = bool(vme_files)
        
        input_stems = [os.path.splitext(os.path.basename(f))[0] for f in vme_files]
        if not input_stems:
            input_stems = [f"WCTE_offline_R{run_no}S0_VME_matched"]
            problems.append("missing raw data")

        # 2. Pipeline Logs Check
        log_matches = []
        for ldir in args.logs_dirs:
            matches = glob.glob(os.path.join(ldir, f"pipeline_{run_no}.out"))
            if matches:
                log_matches = matches
                break

        has_log = bool(log_matches)
        log_info = parse_log(log_matches[0]) if has_log else {}

        # 2b. Beam rerun log override
        # If a beam-only rerun log exists, use it to determine beam step status
        # instead of the original pipeline log (where we know beam failed).
        beam_rerun_log = os.path.join(BEAM_RERUN_LOGS_DIR, f"beam_{run_no}.out")
        if os.path.exists(beam_rerun_log):
            rerun_info = parse_log(beam_rerun_log)
            # Override only the beam step status from the rerun log
            if "steps" not in log_info:
                log_info["steps"] = {}
            log_info["steps"]["beam"] = rerun_info.get("steps", {}).get("beam", "not_run")
            print(f"  Run {run_no}: using beam rerun log (beam step = {log_info['steps']['beam']})")

        try:
            run_info = get_run_info(run_no)
            trigger_type = run_info["trigger_type"]
            beam_analysis_type = run_info["beam_analysis_type"]
        except ValueError as e:
            print(f"Warning: {e}")
            trigger_type = "hw"
            beam_analysis_type = "normal"

        if beam_analysis_type in ["normal", "missing_act"]:
            beam_expected = True
            beam_skip_reason = None
        else:
            beam_expected = False
            beam_skip_reason = beam_analysis_type

        run_dir = os.path.join(args.output_base, str(run_no))

        if not has_log:
            if os.path.exists(run_dir):
                if "missing raw data" not in problems:
                    problems.append("production pipeline still running")
            else:
                if "missing raw data" not in problems:
                    problems.append("pipeline not run")
                continue
        else:
            failed_steps = [name for name, status in log_info.get("steps", {}).items() if status == "failed"]
            
            if not beam_expected and "beam" in failed_steps:
                failed_steps.remove("beam")
                
            is_failed = False
            if not log_info.get("pipeline_complete"):
                is_failed = True
            elif len(failed_steps) > 0:
                is_failed = True
            elif log_info.get("pipeline_step_failed"):
                if not beam_expected and log_info.get("steps", {}).get("beam") == "failed":
                    is_failed = False
                else:
                    is_failed = True
                    
            if is_failed:
                failed_production_counter += 1
                if "missing raw data" not in problems:
                    if "beam" in failed_steps:
                        problems.append("beam processing failed")
                    else:
                        problems.append("production pipeline failed")
                
        # 3. Data Quality & Beam Metrics Extraction using Uproot
        total_triggers = 0
        total_bad_triggers = 0
        total_hits = 0
        total_bad_hits = 0
        n_good_pmt_channels = None
        sidecars_read = 0
        beam_files_read = 0
        total_vme_triggers = 0
        bad_vme_triggers = 0

        extracted_p_muon = None
        extracted_p_pion = None
        extracted_p_proton = None

        try:
            import uproot
            
            # Don't extract metrics if the pipeline is still running
            extract_stems = [] if "production pipeline still running" in problems else input_stems
            
            for stem in extract_stems:
                files = output_files_for_stem(stem, run_dir, trigger_type)
                
                # --- DQ Data ---
                dq_file = files.get("dq")
                if dq_file and os.path.exists(dq_file):
                    try:
                        with uproot.open(dq_file) as df:
                            if "Metrics" in df:
                                mets_tree = df["Metrics"]
                                sidecars_read += 1
                                total_triggers += int(mets_tree["n_triggers"].array()[0])
                                total_bad_triggers += int(mets_tree["n_bad_triggers"].array()[0])
                                total_hits += int(mets_tree["n_hits"].array()[0])
                                total_bad_hits += int(mets_tree["n_bad_hits"].array()[0])
                                if "n_good_pmt_channels" in mets_tree.keys():
                                    val = int(mets_tree["n_good_pmt_channels"].array()[0])
                                    if n_good_pmt_channels is None:
                                        n_good_pmt_channels = val
                                    else:
                                        if n_good_pmt_channels != val:
                                            print(f"Warning: n_good_pmt_channels changes in run {run_no}! Was {n_good_pmt_channels}, now {val} in file {stem}")
                                        n_good_pmt_channels = min(n_good_pmt_channels, val)
                    except Exception as e:
                        print(f"Error reading DQ root file {dq_file}: {e}")

                # --- Beam Data ---
                beam_file = files.get("beam")
                if beam_file and os.path.exists(beam_file):
                    try:
                        with uproot.open(beam_file) as bdf:
                            beam_files_read += 1
                            
                            if "beam_analysis" in bdf:
                                ba_tree = bdf["beam_analysis"]
                                if "digi_issues_bitmask" in ba_tree.keys():
                                    digi_mask = ba_tree["digi_issues_bitmask"].array(library="np")
                                    import numpy as np
                                    total_vme_triggers += len(digi_mask)
                                    bad_vme_triggers += int(np.sum(digi_mask != 0))

                            if "scalar_results" in bdf:
                                sr_tree = bdf["scalar_results"]
                                for k in ["n_electrons", "n_muons", "n_pions", "n_protons"]:
                                    if k in sr_tree.keys():
                                        arr = sr_tree[k].array()
                                        if len(arr) > 0:
                                            beam_metrics[k] += int(arr[0])

                                if extracted_p_muon is None and "momentum_mean_muon" in sr_tree.keys():
                                    arr = sr_tree["momentum_mean_muon"].array()
                                    if len(arr) > 0: extracted_p_muon = float(arr[0])
                                if extracted_p_pion is None and "momentum_mean_pion" in sr_tree.keys():
                                    arr = sr_tree["momentum_mean_pion"].array()
                                    if len(arr) > 0: extracted_p_pion = float(arr[0])
                                if extracted_p_proton is None and "momentum_mean_proton" in sr_tree.keys():
                                    arr = sr_tree["momentum_mean_proton"].array()
                                    if len(arr) > 0: extracted_p_proton = float(arr[0])

                            if "run_info" in bdf:
                                ri_tree = bdf["run_info"]
                                if beam_metrics["run_momentum"] is None and "run_momentum" in ri_tree.keys():
                                    arr = ri_tree["run_momentum"].array()
                                    if len(arr) > 0:
                                        beam_metrics["run_momentum"] = float(arr[0])
                                if beam_metrics["ACT_n_eveto"] is None and "n_eveto" in ri_tree.keys():
                                    arr = ri_tree["n_eveto"].array()
                                    if len(arr) > 0:
                                        beam_metrics["ACT_n_eveto"] = float(arr[0])
                                if beam_metrics["act_n_tagger"] is None and "n_tagger" in ri_tree.keys():
                                    arr = ri_tree["n_tagger"].array()
                                    if len(arr) > 0:
                                        beam_metrics["act_n_tagger"] = float(arr[0])
                    except Exception as e:
                        print(f"Error reading beam root file {beam_file}: {e}")

        except ImportError:
            print("Warning: uproot not installed, cannot extract ROOT data")

        if beam_metrics["run_momentum"] is not None:
            p_nom = beam_metrics["run_momentum"]
            p_mag = abs(p_nom)
            if p_nom > 0: #positive polarity 
                if p_mag > 650:
                    beam_metrics["extracted_beam_momentum"] = extracted_p_proton
                elif p_mag > 300:
                    beam_metrics["extracted_beam_momentum"] = extracted_p_pion
                else:
                    beam_metrics["extracted_beam_momentum"] = extracted_p_muon
            else: #negative polarity
                if p_mag > 300:
                    beam_metrics["extracted_beam_momentum"] = extracted_p_pion
                else:
                    beam_metrics["extracted_beam_momentum"] = extracted_p_muon

        # 4. Finalize DQ Statistics
        if sidecars_read > 0:
            trig_pct = round(100.0 * total_bad_triggers / total_triggers, 2) if total_triggers > 0 else 0.0
            hit_pct = round(100.0 * total_bad_hits / total_hits, 2) if total_hits > 0 else 0.0

            data_quality = {
                "n_good_pmt_channels": n_good_pmt_channels,
                "n_triggers": total_triggers,
                "n_bad_triggers": total_bad_triggers,
                "bad_trig_pct": trig_pct,
                "n_hits": total_hits,
                "n_bad_hits": total_bad_hits,
                "bad_hit_pct": hit_pct
            }
            this_event_dq_problem =0
            if n_good_pmt_channels is not None and n_good_pmt_channels < 900:
                problems.append("too few stable pmts")
                dq_problem_counter+=1
                this_event_dq_problem=1
            
            if trig_pct > 30.0:
                problems.append("too many bad triggers")
                if this_event_dq_problem == 0:
                    dq_problem_counter+=1
            
            
        elif ("missing raw data" not in problems and 
              "production pipeline failed" not in problems and 
              "production pipeline still running" not in problems):
             # if we haven't read sidecars, and we didn't fail earlier, maybe dq was missing
             problems.append("missing DQ results")

        if total_vme_triggers > 0:
            data_quality["bad_vme_trigger_pct"] = round(100.0 * bad_vme_triggers / total_vme_triggers, 2)
        else:
            data_quality["bad_vme_trigger_pct"] = None

        # Set None if no beam file found at all
        if beam_files_read == 0:
            beam_metrics = None

        if beam_expected and beam_metrics is None:
            if ("missing raw data" not in problems and 
                "production pipeline failed" not in problems and 
                "production pipeline still running" not in problems):
                problems.append("beam processing failed")

        if not problems:
            problems.append("none")
            ready_to_merge = True
            no_problem_counter+=1
        else:
            ready_to_merge = False

        trigger_name = slow_control_data[run_no_str]['trigger_name']
        wb_config = tooldaq_config_data[trigger_name]['device_configs']['WCTE_RBU']['WindowBuilder']
        window_pre_trigger = wb_config['main_pre_trigger']
        window_post_trigger = wb_config['main_post_trigger']

        json_out[str(run_no)] = {
            "ready_to_merge": ready_to_merge,
            "problems": problems,
            "trigger_type": trigger_type,
            "trigger_config": run.get("trigger_config"),
            "beam_expected": beam_expected,
            "beam_skip_reason": beam_skip_reason,
            "readout_window_length": (window_pre_trigger + window_post_trigger)*8.0,
            "data_quality": data_quality,
            "beam_metrics": beam_metrics
        }

    with open(args.json_output, "w") as f:
        json.dump(json_out, f, indent=2)

    print(f"Wrote merge status JSON with {len(json_out)} valid runs to {args.json_output}")
    print("No problem runs:",no_problem_counter)
    print("Failed production runs:",failed_production_counter)
    print("DQ problem runs:",dq_problem_counter)

if __name__ == "__main__":
    main()
