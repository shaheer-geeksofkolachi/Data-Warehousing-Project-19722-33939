"""Small openpyxl toolkit shared by the Phase 2 workbook builders (Arial, styled tables, notes, formulas, images)."""
import json
import datetime as dt
from pathlib import Path

import pandas as pd
from openpyxl import Workbook
from openpyxl.drawing.image import Image as XLImage
from openpyxl.styles import Alignment, Border, Font, PatternFill, Side
from openpyxl.utils import get_column_letter
from openpyxl.worksheet.table import Table, TableStyleInfo

FONT = "Arial"
NAVY, BLUE, LIGHT, YELLOW = "1F3864", "2F5597", "DDEBF7", "FFF2CC"
thin = Side(style="thin", color="BFBFBF")
BORDER = Border(left=thin, right=thin, top=thin, bottom=thin)


class Book:
    def __init__(self):
        self.wb = Workbook()
        self.wb.remove(self.wb.active)
        self.toc = []
        self._t = 0

    def sheet(self, name, title, purpose):
        ws = self.wb.create_sheet(name)
        ws.sheet_view.showGridLines = False
        ws["A1"] = title
        ws["A1"].font = Font(name=FONT, size=14, bold=True, color=NAVY)
        ws["A2"] = purpose
        ws["A2"].font = Font(name=FONT, size=9, italic=True, color="595959")
        self.toc.append((name, title, purpose))
        return ws

    def write_df(self, ws, df, row, col=1, name=None, widths=None, wrap=(), fmts=None, max_w=60, blue=()):
        df = df.copy()
        for c in df.columns:
            if pd.api.types.is_datetime64_any_dtype(df[c]) and getattr(df[c].dt, "tz", None) is not None:
                df[c] = df[c].dt.tz_localize(None)
        for j, h in enumerate(df.columns):
            c = ws.cell(row=row, column=col + j, value=str(h))
            c.font = Font(name=FONT, size=9, bold=True, color="FFFFFF")
            c.fill = PatternFill("solid", fgColor=BLUE)
            c.alignment = Alignment(horizontal="center", vertical="center", wrap_text=True)
            c.border = BORDER
        for i, r in enumerate(df.itertuples(index=False), start=1):
            for j, v in enumerate(r):
                try:
                    if v is not None and not isinstance(v, (str, list, dict)) and pd.isna(v):
                        v = None
                except (TypeError, ValueError):
                    pass
                if hasattr(v, "item") and not isinstance(v, str):
                    v = v.item()
                if isinstance(v, (dict, list)):
                    v = json.dumps(v)
                if isinstance(v, pd.Timestamp):
                    v = v.to_pydatetime()
                if hasattr(v, "is_integer") and not isinstance(v, float):     # Decimal
                    v = float(v)
                c = ws.cell(row=row + i, column=col + j, value=v)
                c.font = Font(name=FONT, size=9, color="0000FF" if df.columns[j] in blue else "000000")
                c.border = BORDER
                c.alignment = Alignment(vertical="top", wrap_text=df.columns[j] in wrap)
                if isinstance(v, float):
                    c.number_format = "#,##0.00"
                elif isinstance(v, int) and not isinstance(v, bool):
                    c.number_format = "#,##0"
                elif isinstance(v, dt.datetime):
                    c.number_format = "yyyy-mm-dd hh:mm"
                elif isinstance(v, dt.date):
                    c.number_format = "yyyy-mm-dd"
                if fmts and df.columns[j] in fmts:
                    c.number_format = fmts[df.columns[j]]
        if len(df) and name:
            self._t += 1
            ref = f"{get_column_letter(col)}{row}:{get_column_letter(col + len(df.columns) - 1)}{row + len(df)}"
            t = Table(displayName=f"t{self._t}_{name}", ref=ref)
            t.tableStyleInfo = TableStyleInfo(name="TableStyleLight9", showRowStripes=True)
            ws.add_table(t)
        for j, h in enumerate(df.columns):
            L = get_column_letter(col + j)
            w = (widths or {}).get(h) or min(max([len(str(h))] + [len(str(x)) for x in df[h].head(200)]) + 2, max_w)
            ws.column_dimensions[L].width = max(ws.column_dimensions[L].width or 0, w, 8)
        return row + len(df) + 2

    def toc_sheet(self, ws, row):
        label(ws, f"A{row}", "Sheet")
        label(ws, f"B{row}", "Contents")
        for i, (name, title, purpose) in enumerate(self.toc, start=1):
            c = ws.cell(row=row + i, column=1, value=name)
            c.hyperlink = f"#'{name}'!A1"
            c.font = Font(name=FONT, size=9, color="0563C1", underline="single")
            d = ws.cell(row=row + i, column=2, value=f"{title} — {purpose}")
            d.font = Font(name=FONT, size=9)
            d.alignment = Alignment(wrap_text=True)
        ws.column_dimensions["B"].width = 120

    def save(self, path):
        for w in self.wb.worksheets:
            w.sheet_properties.tabColor = NAVY if w.title[:2] in ("00", "01", "02") else BLUE
        self.wb._sheets.sort(key=lambda s: s.title)
        self.wb.active = 0
        self.wb.save(path)


def section(ws, row, text, col=1):
    ws.cell(row=row, column=col, value=text).font = Font(name=FONT, size=11, bold=True, color=BLUE)
    return row + 1


def note(ws, row, text, col=1, cols=10, bold=False, size=9, color="404040", italic=False, height=None):
    c = ws.cell(row=row, column=col, value=text)
    c.font = Font(name=FONT, size=size, italic=italic, bold=bold, color=color)
    c.alignment = Alignment(wrap_text=True, vertical="top")
    ws.merge_cells(start_row=row, start_column=col, end_row=row, end_column=col + cols - 1)
    ws.row_dimensions[row].height = height or max(15, 13 * (1 + len(text) // (cols * 12)))
    return row + 1


def label(ws, ref, text, fill=LIGHT, bold=True):
    ws[ref] = text
    ws[ref].font = Font(name=FONT, size=9, bold=bold)
    ws[ref].fill = PatternFill("solid", fgColor=fill)
    ws[ref].border = BORDER
    ws[ref].alignment = Alignment(wrap_text=True, vertical="top")


def fcell(ws, ref, formula, fmt="#,##0", bold=False):
    ws[ref] = formula
    ws[ref].font = Font(name=FONT, size=9, bold=bold)
    ws[ref].number_format = fmt
    ws[ref].border = BORDER


def inp(ws, ref, value, fmt="#,##0"):
    ws[ref] = value
    ws[ref].font = Font(name=FONT, size=9, color="0000FF")
    ws[ref].number_format = fmt
    ws[ref].border = BORDER


def image(ws, path, anchor, width=None):
    if Path(path).exists():
        img = XLImage(str(path))
        if width:
            r = width / img.width
            img.width, img.height = width, int(img.height * r)
        ws.add_image(img, anchor)
        return img.height
    return 0


def chart_style(ch):
    ch.roundedCorners = False
    if ch.legend is not None:
        ch.legend.overlay = False
    if ch.title is not None:
        ch.title.overlay = False
    ch.x_axis.delete = False
    ch.y_axis.delete = False
