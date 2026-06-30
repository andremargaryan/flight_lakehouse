from __future__ import annotations

import dash_bootstrap_components as dbc
import plotly.express as px
from dash import Dash, Input, Output, dcc, html

from dashboard.data import get_gold, get_positions

app = Dash(
    __name__,
    external_stylesheets=[dbc.themes.FLATLY],
    title="FlightOps",
    suppress_callback_exceptions=True,
)
server = app.server

COLORS = {"en vol": "#2a78d6", "au sol": "#eda100"}

app.layout = dbc.Container(
    [
        html.H3("FlightOps Lakehouse", className="mt-3"),
        html.P("Monitoring du trafic aérien — streaming + analytics", className="text-muted"),
        dcc.Tabs(
            id="tabs",
            value="carte",
            children=[
                dcc.Tab(label="Carte live", value="carte"),
                dcc.Tab(label="Retards par compagnie", value="compagnies"),
                dcc.Tab(label="Trafic par aéroport", value="aeroports"),
            ],
        ),
        dcc.Loading(html.Div(id="contenu", className="mt-3")),
    ],
    fluid=True,
)


def build_map(df) -> object:
    fig = px.scatter_geo(
        df,
        lat="latitude",
        lon="longitude",
        color="statut",
        color_discrete_map=COLORS,
        hover_name="callsign",
        hover_data={
            "compagnie": True,
            "origin_country": True,
            "latitude": False,
            "longitude": False,
        },
        scope="europe",
    )
    fig.update_geos(center={"lat": 46.6, "lon": 2.5}, projection_scale=3.2, showcountries=True)
    fig.update_layout(
        margin={"r": 0, "t": 30, "l": 0, "b": 0},
        legend_title_text="",
        title=f"{len(df)} avions affichés",
    )
    return fig


def vue_carte() -> list:
    df = get_positions()
    connus = df[df["compagnie_code"] != ""]["compagnie"].value_counts().head(25)
    options = [{"label": "Toutes les compagnies", "value": "ALL"}] + [
        {"label": f"{nom} ({n})", "value": nom} for nom, n in connus.items()
    ]
    return [
        dcc.Dropdown(
            id="carte-airline",
            options=options,
            value="ALL",
            clearable=False,
            style={"maxWidth": "360px"},
            className="mb-2",
        ),
        dcc.Graph(id="carte-graph", style={"height": "68vh"}),
    ]


def vue_compagnies() -> list:
    df = get_gold("retards_par_compagnie").sort_values("pct_vols_en_retard")
    fig = px.bar(
        df,
        x="pct_vols_en_retard",
        y="airline_name",
        orientation="h",
        labels={"pct_vols_en_retard": "% vols en retard (>15 min)", "airline_name": ""},
        text="pct_vols_en_retard",
    )
    fig.update_layout(margin={"r": 10, "t": 10, "l": 10, "b": 10}, height=500)
    return [dcc.Graph(figure=fig)]


def vue_aeroports() -> list:
    df = get_gold("trafic_par_aeroport").head(25)
    fig = px.scatter(
        df,
        x="nb_departs",
        y="pct_departs_en_retard",
        size="nb_departs",
        text="aeroport",
        labels={"nb_departs": "Nombre de départs", "pct_departs_en_retard": "% départs en retard"},
    )
    fig.update_traces(textposition="top center")
    fig.update_layout(margin={"r": 10, "t": 10, "l": 10, "b": 10}, height=500)
    return [dcc.Graph(figure=fig)]


@app.callback(Output("contenu", "children"), Input("tabs", "value"))
def afficher_onglet(onglet: str) -> list:
    if onglet == "carte":
        return vue_carte()
    if onglet == "compagnies":
        return vue_compagnies()
    return vue_aeroports()


@app.callback(Output("carte-graph", "figure"), Input("carte-airline", "value"))
def filtrer_carte(compagnie: str) -> object:
    df = get_positions()
    if compagnie and compagnie != "ALL":
        df = df[df["compagnie"] == compagnie]
    return build_map(df)


if __name__ == "__main__":
    app.run(host="127.0.0.1", port=8050, debug=False)
