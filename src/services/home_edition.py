"""SongBox editorial selections. No provider artwork, IDs or listening history stored."""

from datetime import date, datetime, timezone

# Each rotation pairs a record with a different scene to avoid repeating artists.
EDITIONS = {
    "MX": (
        ("Hasta la Raíz", "Natalia Lafourcade", "Pop alternativo", ["Hello Seahorse!", "Little Jesus", "Technicolor Fabrics"]),
        ("Re", "Café Tacvba", "Voces de autor", ["Silvana Estrada", "Kevin Kaarl", "Bratty"]),
        ("Marchita", "Silvana Estrada", "Rock mexicano", ["Zoé", "Caifanes", "Café Tacvba"]),
        ("Aztlán", "Zoé",
         "Regional mexicano", ["Carín León", "Grupo Frontera", "Christian Nodal"]),
    ),
    "ES": (
        ("El Mal Querer", "ROSALÍA", "Indie español", ["Vetusta Morla", "Love of Lesbian", "Dorian"]),
        ("El Madrileño", "C. Tangana", "Pop alternativo", ["Amaia", "Zahara", "La Bien Querida"]),
        ("Cuando No Sé Quién Soy", "Amaia", "Nuevos aires del flamenco", ["María José Llergo", "Israel Fernández", "Rocío Márquez"]),
        ("Un día en el mundo", "Vetusta Morla", "Pop electrónico", ["Rigoberta Bandini", "Delaporte", "La Casa Azul"]),
    ),
}


def home_edition(market, today=None):
    rotation = EDITIONS.get(market)
    if not rotation:
        return None
    today = today or datetime.now(timezone.utc).date()
    week = (today - date(2026, 12, 14)).days // 7
    title, artist, scene, artists = rotation[week % len(rotation)]
    return {"market": market, "week": week, "record": {"title": title, "artist": artist},
            "scene": {"title": scene, "artists": artists}}
