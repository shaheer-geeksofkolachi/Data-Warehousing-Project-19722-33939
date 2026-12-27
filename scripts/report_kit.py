"""Shared reportlab styles and helpers for the phase reports (paragraph styles, bullets, images, tables)."""
import sys
from pathlib import Path

import duckdb
import pandas as pd
import psycopg2
from PIL import Image as PILImage
from reportlab.lib import colors
from reportlab.lib.enums import TA_JUSTIFY
from reportlab.lib.pagesizes import A4
from reportlab.lib.styles import ParagraphStyle, getSampleStyleSheet
from reportlab.lib.units import cm
from reportlab.platypus import (Image, ListFlowable, ListItem, PageBreak, Paragraph, SimpleDocTemplate, Spacer, Table,
                                TableStyle)

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))


ss = getSampleStyleSheet()
NAVY = colors.HexColor("#1F3864")
BODY = ParagraphStyle("b", parent=ss["Normal"], fontName="Helvetica", fontSize=10, leading=12.4, alignment=TA_JUSTIFY, spaceAfter=3)
SMALL = ParagraphStyle("s", parent=BODY, fontSize=8, leading=9.6, textColor=colors.HexColor("#404040"))
H1 = ParagraphStyle("h1", parent=ss["Heading1"], fontName="Helvetica-Bold", fontSize=15.5, leading=19, textColor=NAVY, spaceAfter=2)
H2 = ParagraphStyle("h2", parent=ss["Heading2"], fontName="Helvetica-Bold", fontSize=11.5, textColor=NAVY, spaceAfter=2, spaceBefore=4)
BUL = ParagraphStyle("bul", parent=BODY, alignment=0, spaceAfter=1)
P = lambda t, st=BODY: Paragraph(t, st)


def bullets(items):
    return ListFlowable([ListItem(P(i, BUL), leftIndent=10, value="•") for i in items], bulletType="bullet", start="•",
                        leftIndent=12, bulletFontSize=9)


def img(path, w_cm, max_h_cm=None):
    im = PILImage.open(path)
    w = w_cm * cm
    h = w * im.height / im.width
    if max_h_cm and h > max_h_cm * cm:
        h = max_h_cm * cm
        w = h * im.width / im.height
    return Image(str(path), width=w, height=h)


def crop(tag, slug, top, bottom, name, left=260):
    im = PILImage.open(SHOTS / tag / f"{slug}.png")
    out = CROPS / f"{name}.png"
    im.crop((left, top, im.width, min(bottom, im.height))).save(out)
    return out


def tbl(rows, widths, font=8.2):
    cell = ParagraphStyle("c", parent=BODY, fontSize=font, leading=font + 1.6, alignment=0, spaceAfter=0)
    head = ParagraphStyle("hd", parent=cell, fontName="Helvetica-Bold", textColor=colors.white)
    data = [[Paragraph(str(v), head if i == 0 else cell) for v in r] for i, r in enumerate(rows)]
    t = Table(data, colWidths=[w * cm for w in widths], repeatRows=1)
    t.setStyle(TableStyle([("BACKGROUND", (0, 0), (-1, 0), colors.HexColor("#2F5597")),
                           ("GRID", (0, 0), (-1, -1), 0.3, colors.HexColor("#BFBFBF")), ("VALIGN", (0, 0), (-1, -1), "TOP"),
                           ("ROWBACKGROUNDS", (0, 1), (-1, -1), [colors.white, colors.HexColor("#F2F2F2")]),
                           ("LEFTPADDING", (0, 0), (-1, -1), 3), ("RIGHTPADDING", (0, 0), (-1, -1), 3),
                           ("TOPPADDING", (0, 0), (-1, -1), 1.2), ("BOTTOMPADDING", (0, 0), (-1, -1), 1.2)]))
    return t


def footer(canvas, doc):
    canvas.saveState()
    canvas.setFont("Helvetica", 8)
    canvas.setFillColor(colors.HexColor("#7F7F7F"))
    canvas.drawString(1.4 * cm, 0.8 * cm, "Phase.2.Report — Inventory, Expiry & Replenishment data mart · Data Analytics & Warehousing, Fall 2026")
    canvas.drawRightString(A4[0] - 1.4 * cm, 0.8 * cm, f"Page {doc.page}")
    canvas.restoreState()


