#!/usr/bin/env python3
import json
import os

MERGE_STATUS_JSON = "merge_status.json"
GOOGLE_SHEET_JSON = "/eos/experiment/wcte/configuration/run_info/google_sheet_beam_data.json"
OUTPUT_HTML = "merge_status_report.html"
OUTPUT_HTML_PASTE = "merge_status_tables_only.html"

def get_gd_status(run_no):
    if run_no < 2340:
        return "no Gd"
    elif run_no >= 2366:
        return "0.03%"
    else:
        return "Gd loading"

def process_colors(sorted_group):
    current_color_idx = 0
    colors = ["background-color: #e6f2ff;", ""] # light pastel blue and off
    last_bin = None
    
    result = []
    for item in sorted_group:
        row = item[1]
        bm = row[1]
        try:
            bm_val = float(bm)
            is_pos = bm_val > 0
            current_bin = (is_pos, int(abs(bm_val) // 100))
            if last_bin is None:
                last_bin = current_bin
            elif current_bin != last_bin:
                current_color_idx = 1 - current_color_idx
                last_bin = current_bin
            color = colors[current_color_idx]
        except (ValueError, TypeError):
            color = ""
        result.append((row, color))
    return result

def generate_failed_table(title, rows, for_paste=False):
    html = f"<h2>{title}</h2>\n"
    if not rows:
        html += "<p>No runs found for this category.</p>\n"
        return html
        
    if for_paste:
        html += '<div style="overflow-x:auto;">\n'
        html += '<table>\n  <tr>\n'
    else:
        html += "<table>\n  <tr>\n"

    for h in ["Run Number", "Beam Momentum (MeV)", "Reason for Failure"]:
        html += f"    <th>{h}</th>\n"
    html += "  </tr>\n"
    
    for row, color in rows:
        style = f' style="{color}"' if color else ""
        html += f"  <tr{style}>\n"
        for item in row:
            html += f"    <td>{item if item is not None else 'N/A'}</td>\n"
        html += "  </tr>\n"
    html += "</table>\n"
    if for_paste:
        html += "</div>\n"
    return html

def generate_html_table(title, rows, for_paste=False):
    html = f"<h2>{title}</h2>\n"
    if not rows:
        html += "<p>No runs found for this category.</p>\n"
        return html
        
    if for_paste:
        html += '<div style="overflow-x:auto;">\n'
        html += '<table>\n'
    else:
        html += "<table>\n"
    html += "  <tr>\n"
    headers = [
        "Run Number", "Beam Momentum (MeV)", "Measured Beam Momentum (MeV)", 
        "Readout Window Length (ns)", "Trigger Config", "n Good PMT Channels", 
        "n Triggers", "Bad Trig (%)", "Bad VME Trigger (%)", 
        "n Electrons", "n Muons", "n Pions", "n Protons",
        "ACT n eVeto", "ACT n Tagger", "Gd Status",
        "Bubble Affected", "Beam Data Link"
    ]
    for h in headers:
        html += f"    <th>{h}</th>\n"
    html += "  </tr>\n"
    
    for row, color in rows:
        style = f' style="{color}"' if color else ""
        html += f"  <tr{style}>\n"
        for item in row:
            html += f"    <td>{item if item is not None else 'N/A'}</td>\n"
        html += "  </tr>\n"
    html += "</table>\n"
    if for_paste:
        html += "</div>\n"
    return html

def main():
    if not os.path.exists(MERGE_STATUS_JSON):
        print(f"Error: {MERGE_STATUS_JSON} not found!")
        return

    with open(MERGE_STATUS_JSON, "r") as f:
        merge_data = json.load(f)

    sheet_bm = {}
    sheet_act3 = {}
    if os.path.exists(GOOGLE_SHEET_JSON):
        with open(GOOGLE_SHEET_JSON, "r") as f:
            sheet_data = json.load(f)
            for row in sheet_data:
                run_no_str = str(row.get("run_number", "")).strip()
                bm_str = str(row.get("beam_momentum", "")).strip()
                act3_str = str(row.get("act3", "")).strip().lower()
                if run_no_str:
                    try:
                        r_no = int(run_no_str)
                        if bm_str:
                            sheet_bm[r_no] = float(bm_str)
                        sheet_act3[r_no] = act3_str
                    except ValueError:
                        pass

    # Groups
    tagged_gamma = []
    tagged_gamma_calib = []
    charged_particle = []
    special_run = []
    failed_runs = []

    for run_str, data in merge_data.items():
        try:
            run_no = int(run_str)
        except ValueError:
            print("Weird run string", run_str)
            continue

        trigger_config = data.get("trigger_config") or ""
        
        # Decide grouping
        if trigger_config.startswith("TP"):
            target_group = tagged_gamma
        elif trigger_config.startswith("T0TOF"):
            target_group = tagged_gamma_calib
        elif trigger_config.startswith("LEP") or trigger_config.startswith("LEE"):
            target_group = charged_particle
        else:
            target_group = special_run

        # Get Beam Momentum
        bm = None
        bm_source = ""
        # Check merge_metrics first
        beam_metrics = data.get("beam_metrics") or {}
        merge_bm = beam_metrics.get("run_momentum")
        if merge_bm is not None:
            bm = float(merge_bm)
            bm_source = bm
        else:
            # Fallback to sheet
            if run_no in sheet_bm:
                bm = sheet_bm[run_no]
                bm_source = bm
            else:
                bm_source = "N/A"

        # Other fields
        ext_bm = beam_metrics.get("extracted_beam_momentum")
        if ext_bm is not None:
            ext_bm = round(float(ext_bm), 2)
            
        if data.get("trigger_type") == "hw":
            readout_window = 64 * 8
        else:
            readout_window = data.get("readout_window_length")        
        dq = data.get("data_quality") or {}
        n_good_pmt = dq.get("n_good_pmt_channels")
        n_trig = dq.get("n_triggers")
        bad_trig_pct = dq.get("bad_trig_pct")
        bad_vme_trig_pct = dq.get("bad_vme_trigger_pct")
        
        n_e = beam_metrics.get("n_electrons")
        n_mu = beam_metrics.get("n_muons")
        n_pi = beam_metrics.get("n_pions")
        n_p = beam_metrics.get("n_protons")
        act_n_eveto = beam_metrics.get("ACT_n_eveto")
        act_n_tagger = beam_metrics.get("act_n_tagger")
        
        #if no group 2 don't use the dummy value
        act3_status = sheet_act3.get(run_no, "")
        if act3_status in ["out", "none"]:
            act_n_tagger = "N/A"

        # Sorting order: negative polarity (-100, -200, ...), then positive polarity (100, 200, ...)
        if bm is not None:
            # Using tuple (is_positive, magnitude). 
            # This makes negatives come first, sorted by abs(bm) ascending (-100, -200)
            # Then positives, sorted by bm ascending (100, 200).
            sort_key = (bm > 0, abs(bm))
        else:
            sort_key = (True, float('inf'))

        if data.get("ready_to_merge") is False:
            problems = data.get("problems", [])
            problem_str = ", ".join(problems) if isinstance(problems, list) else str(problems)
            failed_runs.append((sort_key, [run_no, bm_source, problem_str], ""))
            continue

        gd_status = get_gd_status(run_no)
        bubble_affected = "True" if run_no > 2161 else "False"
        
        if data.get("beam_expected"):
            beam_link = f'<a href="https://cernbox.cern.ch/files/spaces/eos/experiment/wcte/data/2025_commissioning/processed_offline_data/production_v1_0/{run_no}/beam_data/" target="_blank">Beam Data</a>'
        else:
            beam_link = "N/A"

        row_data = [
            run_no,
            bm_source,
            ext_bm,
            readout_window,
            trigger_config,
            n_good_pmt,
            n_trig,
            bad_trig_pct,
            bad_vme_trig_pct,
            n_e,
            n_mu,
            n_pi,
            n_p,
            act_n_eveto,
            act_n_tagger,
            gd_status,
            bubble_affected,
            beam_link
        ]
            
        target_group.append((sort_key, row_data, ""))

    # Sort each group by the beam momentum
    tagged_gamma.sort(key=lambda x: x[0])
    tagged_gamma_calib.sort(key=lambda x: x[0])
    charged_particle.sort(key=lambda x: x[0])
    special_run.sort(key=lambda x: x[0])
    failed_runs.sort(key=lambda x: x[0])

    tables_html_normal = ""
    tables_html_normal += generate_html_table("Tagged Gamma (TP)", process_colors(tagged_gamma), for_paste=False)
    tables_html_normal += generate_html_table("Tagged Gamma Calibration (T0TOF)", process_colors(tagged_gamma_calib), for_paste=False)
    tables_html_normal += generate_html_table("Charged Particle (LEP/LEE)", process_colors(charged_particle), for_paste=False)
    tables_html_normal += generate_html_table("Special Run (Other)", process_colors(special_run), for_paste=False)
    tables_html_normal += generate_failed_table("Failed Runs", process_colors(failed_runs), for_paste=False)

    tables_html_paste = ""
    tables_html_paste += generate_html_table("Tagged Gamma (TP)", process_colors(tagged_gamma), for_paste=True)
    tables_html_paste += generate_html_table("Tagged Gamma Calibration (T0TOF)", process_colors(tagged_gamma_calib), for_paste=True)
    tables_html_paste += generate_html_table("Charged Particle (LEP/LEE)", process_colors(charged_particle), for_paste=True)
    tables_html_paste += generate_html_table("Special Run (Other)", process_colors(special_run), for_paste=True)
    tables_html_paste += generate_failed_table("Failed Runs", process_colors(failed_runs), for_paste=True)

    html_content = f"""<!DOCTYPE html>
<html>
<head>
<meta charset="utf-8">
<title>Production v1.0 Data</title>
<style>
    body {{ font-family: Arial, sans-serif; margin: 20px; }}
    table {{ border-collapse: collapse; width: 100%; margin-bottom: 30px; font-size: 14px; }}
    th, td {{ border: 1px solid #ddd; padding: 8px; text-align: right; }}
    th {{ background-color: #f2f2f2; text-align: center; }}
    tr:nth-child(even) {{ background-color: #f9f9f9; }}
    tr:hover {{ background-color: #f1f1f1; }}
    h1, h2 {{ color: #333; }}
</style>
</head>
<body>
<h1>Production v1.0 Data</h1>
{tables_html_normal}
</body>
</html>"""

    with open(OUTPUT_HTML, "w") as f:
        f.write(html_content)

    with open(OUTPUT_HTML_PASTE, "w") as f:
        f.write(tables_html_paste)

    print(f"Generated {OUTPUT_HTML} and {OUTPUT_HTML_PASTE} successfully.")

if __name__ == "__main__":
    main()
