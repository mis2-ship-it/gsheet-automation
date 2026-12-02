SALES TAB: DOWNLOAD (EXCEL) FOR ALL SECTIONS, AND PRINT / PDF

WHAT THE MANAGER SEES
  - A bar above the first section of the Sales tab:
      Excel: all sections   one workbook, with a sheet for each section on the page
      Print / PDF           prints the page (File > Save as PDF in the print dialog)
  - An "Excel" button at the top right of each section: that section as its own workbook.

WHAT IS IN THE FILE
  - Each sheet is named after its section heading (at most 31 characters).
  - The headings, the notes under them, and every table, in the order they appear on the screen.
  - Numbers are numbers (₹4,10,000 becomes 410000; −12.8% becomes -12.8). Text such as Nov-26 stays text.
  - The file reflects what is on screen: the month, the filters and the store choices in use.
  - The store window (opened from the Live tab) is left out.
  - Charts are not in the file (the figures in the chart's table are).

HOW IT WORKS
  The module reads the sections on the page (section.block with h2, p and table) and writes an Excel workbook in the
  Excel 2003 XML format. Excel opens it directly; it may ask to confirm the file format: choose Yes.
  The module wraps render() so the buttons appear after each redraw. It needs no library.
  Sections that do not use the standard section layout are not included. Sections on the Sales tab that use it are included.

FILES
  site/sales-export.js   the module
  site/am.js             the page loader, with sales-export.js added to its list

TESTS (run from the repo root; needs jsdom: npm install jsdom)
  node tests/test_sales_export.js   (24 checks, against a real DOM)

NOT IN THIS PACK
  - PowerPoint download. A PowerPoint file needs a PPT library; the browser can build one, but it is a larger build.
    The November deck from earlier is a static file; say if the manager needs a PowerPoint for each month.
