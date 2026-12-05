"""Page count + 'scanned (image-only)' detection. Optional: returns {} if pypdf is missing or the file is unreadable."""
def inspect(path) -> dict:
    try:
        from pypdf import PdfReader
        r = PdfReader(str(path), strict=False)
        if r.is_encrypted and not r.decrypt(""):
            return {"encrypted": True}
        n = len(r.pages)
        chars = sum(len((r.pages[i].extract_text() or "").strip()) for i in range(min(3, n)))
        title = (r.metadata.title if r.metadata else None) or None
        return {"pages": n, "scanned": n > 0 and chars < 20, "title": title}
    except Exception:
        return {}
