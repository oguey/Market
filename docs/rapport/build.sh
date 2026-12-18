#!/bin/bash
# Rebuilds the report: RAPPORT.md -> .docx (cover, contents, figures) -> Word updates the contents and exports a PDF.
#   NODE_PATH=<folder holding node_modules/docx> bash docs/rapport/build.sh <output folder>
# Word (Windows, through WSL) is used to update the table of contents and export the PDF; without it, open the
# .docx in Word and update the fields (right click > Update field).
set -e
OUT="${1:-.}"; HERE="$(cd "$(dirname "$0")" && pwd)"
node "$HERE/build_report.js" "$HERE/RAPPORT.md" "$OUT/Rapport_FitMarket_Bloc1.docx"
if command -v powershell.exe >/dev/null; then
  W=$(wslpath -w "$OUT/Rapport_FitMarket_Bloc1.docx"); P="${W%.docx}.pdf"
  (cd /mnt/c && powershell.exe -NoProfile -Command "
    \$w = New-Object -ComObject Word.Application; \$w.Visible = \$false
    \$d = \$w.Documents.Open('$W')
    if (\$d.TablesOfContents.Count -gt 0) { \$d.TablesOfContents.Item(1).Update() }
    \$d.Fields.Update() | Out-Null; \$d.Save()
    Write-Output ('pages: ' + \$d.ComputeStatistics(2))
    \$d.SaveAs2('$P', 17); \$d.Close(\$false); \$w.Quit()")
fi
# Word stamps the Windows user as "last modified by": replace it, the report is anonymous
python3 - "$OUT/Rapport_FitMarket_Bloc1.docx" <<'PY'
import re, shutil, sys, zipfile
src = sys.argv[1]; tmp = src + ".tmp"
with zipfile.ZipFile(src) as zin, zipfile.ZipFile(tmp, "w", zipfile.ZIP_DEFLATED) as zout:
    for item in zin.infolist():
        data = zin.read(item.filename)
        if item.filename == "docProps/core.xml":
            data = re.sub(rb"<cp:lastModifiedBy>.*?</cp:lastModifiedBy>", b"<cp:lastModifiedBy>FitMarket</cp:lastModifiedBy>", data)
            data = re.sub(rb"<dc:creator>.*?</dc:creator>", b"<dc:creator>FitMarket</dc:creator>", data)
        zout.writestr(item, data)
shutil.move(tmp, src)
PY
