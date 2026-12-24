"""Tableau de bord métier : où envoyer les taxis dans les prochaines heures ?"""
import json
import os

import pandas as pd
import plotly.express as px
import streamlit as st
from sqlalchemy import URL, create_engine

BLEU = "#257de0"
ORANGE = "#f47230"
DEGRADE = ["#cce3fd", "#84b9f3", "#338ced", "#1b64be", "#0e3d7e"]
JOURS = ["Lun", "Mar", "Mer", "Jeu", "Ven", "Sam", "Dim"]

st.set_page_config("Demande de taxis à New York", "🚕", layout="wide")


@st.cache_resource
def base():
    return create_engine(URL.create(
        "postgresql+psycopg2", "lecteur", os.environ["MDP_LECTEUR"], "postgres", 5432, "decisionnel"))


@st.cache_data(ttl=60)
def lire(requete):
    return pd.read_sql(requete, base())


@st.cache_data
def carte_des_zones():
    with open("/data/sources/zones.geojson") as fichier:
        return json.load(fichier)


def nombre(valeur):
    return f"{valeur:,.0f}".replace(",", " ")


def afficher(figure, hauteur=350):
    figure.update_layout(height=hauteur, margin=dict(l=0, r=0, t=10, b=0), legend_title_text="")
    st.plotly_chart(figure, width="stretch")


st.title("🚕 Demande de taxis à New York")

pret = lire("SELECT to_regclass('restitution.catalogue') IS NOT NULL AS ok")["ok"][0]
if not pret:
    st.info("Le premier passage du pipeline n'est pas terminé. Suivez-le dans Airflow : http://localhost:8080")
    st.stop()

prevoir, direct, analyse, modele, qualite, catalogue = st.tabs(
    ["Où aller ?", "En direct", "Analyse", "Modèle", "Qualité", "Catalogue et RGPD"])

# ---------------------------------------------------------------- Prévision
with prevoir:
    previsions = lire("""
        SELECT p.zone, z.nom_zone, z.arrondissement, p.heure, p.prevision
        FROM restitution.previsions p JOIN restitution.zones z ON z.zone = p.zone
        WHERE p.nb_courses IS NULL ORDER BY p.prevision DESC""")

    # Par défaut, on montre l'heure qui suit celle du direct.
    heures = sorted(previsions["heure"].unique())
    direct_maintenant = lire("SELECT max(heure) AS h FROM restitution.demande_vitesse")["h"][0]
    prochaine = next((h for h in heures if h > direct_maintenant), heures[-1])
    heure = st.select_slider("Heure à prévoir", heures, prochaine, format_func=lambda h: f"{h:%d/%m/%Y %Hh}")
    previsions = previsions[previsions["heure"] == heure].reset_index(drop=True)

    a, b, c = st.columns(3)
    a.metric("Courses prévues", nombre(previsions["prevision"].sum()))
    b.metric("Zone la plus demandée", previsions["nom_zone"][0])
    part = previsions["prevision"].head(10).sum() / previsions["prevision"].sum()
    c.metric("Part des 10 premières zones", f"{part:.0%}")

    gauche, droite = st.columns([3, 2])
    with gauche:
        figure = px.choropleth_map(
            previsions, geojson=carte_des_zones(), locations="zone", color="prevision",
            color_continuous_scale=DEGRADE, hover_name="nom_zone",
            hover_data={"zone": False, "prevision": ":.0f"}, labels={"prevision": "Courses prévues"},
            map_style="white-bg", center={"lat": 40.71, "lon": -73.97}, zoom=9.3)
        figure.update_traces(marker_line_width=0.3, marker_line_color="white")
        afficher(figure, 560)
    with droite:
        st.markdown("**Les 10 zones à privilégier**")
        figure = px.bar(previsions.head(10), x="prevision", y="nom_zone", orientation="h", text_auto=".0f",
                        labels={"prevision": "Courses prévues", "nom_zone": ""}, color_discrete_sequence=[BLEU])
        figure.update_yaxes(autorange="reversed")
        afficher(figure, 500)

# ---------------------------------------------------------------- Temps réel
with direct:
    @st.fragment(run_every=5)
    def vue_en_direct():
        vitesse = pd.read_sql("""
            SELECT heure, sum(nb_courses) AS courses, sum(recette) AS recette
            FROM restitution.demande_vitesse
            WHERE heure > (SELECT max(heure) FROM restitution.demande_vitesse) - INTERVAL '24 hours'
            GROUP BY heure ORDER BY heure""", base())
        if vitesse.empty:
            st.info("Aucun trajet reçu en direct pour l'instant.")
            return
        a, b, c = st.columns(3)
        a.metric("Heure du direct (simulée)", f"{vitesse['heure'].iloc[-1]:%d/%m/%Y %Hh}")
        b.metric("Courses sur 24 h", nombre(vitesse["courses"].sum()))
        c.metric("Recette sur 24 h", nombre(vitesse["recette"].sum()) + " $",
                 help="Sans les zones de moins de 5 trajets par heure, masquées pour le RGPD")
        afficher(px.bar(vitesse, x="heure", y="courses", color_discrete_sequence=[BLEU],
                        labels={"heure": "", "courses": "Courses"}))
        st.caption("Actualisé toutes les 5 secondes. La dernière heure est encore en cours.")

    vue_en_direct()

    st.markdown("**Le temps réel et le batch donnent-ils le même résultat ?**")
    ecarts = lire("SELECT heure, nb_batch, nb_temps_reel, ecart FROM restitution.reconciliation ORDER BY heure DESC")
    if ecarts.empty:
        st.info("Pas encore d'heure couverte par les deux chemins : relancez le pipeline un peu plus tard.")
    else:
        total = ecarts["nb_batch"].sum()
        st.metric("Écart total", f"{ecarts['ecart'].abs().sum() / total:.2%}",
                  help="Somme des écarts divisée par le nombre de courses comptées par le batch")
        st.dataframe(ecarts, width="stretch", hide_index=True, height=250)

# ---------------------------------------------------------------- Cube
with analyse:
    cube = lire("SELECT * FROM restitution.cube")
    arrondissements = sorted(cube["arrondissement"].unique(), key=lambda a: (a != "TOUS", a))
    choix = st.selectbox("Arrondissement", arrondissements)
    cube = cube[cube["arrondissement"] == choix]

    total = cube[(cube["jour"] == 0) & (cube["heure_jour"] == -1)].iloc[0]
    a, b, c = st.columns(3)
    a.metric("Courses", nombre(total["nb_courses"]))
    b.metric("Recette", nombre(total["recette"]) + " $")
    c.metric("Recette par course", f"{total['recette_par_course']:.2f} $")

    st.markdown("**Nombre de courses selon le jour et l'heure**")
    detail = cube[(cube["jour"] > 0) & (cube["heure_jour"] >= 0)]
    grille = detail.pivot(index="jour", columns="heure_jour", values="nb_courses").fillna(0)
    grille.index = [JOURS[j - 1] for j in grille.index]
    afficher(px.imshow(grille, color_continuous_scale=DEGRADE, aspect="auto",
                       labels={"x": "Heure", "y": "", "color": "Courses"}))

    st.markdown("**Recette moyenne d'une course selon l'heure**")
    par_heure = cube[(cube["jour"] == 0) & (cube["heure_jour"] >= 0)].sort_values("heure_jour")
    afficher(px.line(par_heure, x="heure_jour", y="recette_par_course", color_discrete_sequence=[BLEU],
                     labels={"heure_jour": "Heure", "recette_par_course": "Dollars"}), 280)

# ---------------------------------------------------------------- Modèle
with modele:
    st.markdown("**Comparaison des modèles sur les 7 derniers jours**")
    st.dataframe(
        lire("""SELECT modele AS "Modèle", round(mae::numeric, 2) AS "Erreur moyenne (courses)",
                       round(rmse::numeric, 2) AS "RMSE", round(r2::numeric, 3) AS "R²", retenu AS "Retenu"
                FROM restitution.evaluation ORDER BY rmse"""),
        width="stretch", hide_index=True)

    st.caption("Le modèle retenu a la plus petite RMSE. Les références sont de simples calculs, sans apprentissage.")

    st.markdown("**Prévu et réel, toutes zones confondues**")
    suivi = lire("""SELECT heure, sum(nb_courses) AS "Réel", sum(prevision) AS "Prévu"
                    FROM restitution.previsions WHERE nb_courses IS NOT NULL GROUP BY heure ORDER BY heure""")
    afficher(px.line(suivi, x="heure", y=["Réel", "Prévu"], color_discrete_sequence=[BLEU, ORANGE],
                     labels={"heure": "", "value": "Courses"}))

# ---------------------------------------------------------------- Qualité
with qualite:
    controles = lire("SELECT * FROM restitution.qualite ORDER BY date_controle DESC, pct_conforme")
    derniers = controles.drop_duplicates(["lot", "colonne", "controle"])
    a, b = st.columns(2)
    a.metric("Contrôles réussis", f"{derniers['reussi'].sum()} sur {len(derniers)}")
    b.metric("Conformité la plus basse", f"{derniers['pct_conforme'].min():.1f} %")
    st.markdown("**Dernier contrôle Great Expectations de chaque lot**")
    st.dataframe(derniers, width="stretch", hide_index=True)

# ---------------------------------------------------------------- Gouvernance
with catalogue:
    st.markdown("""
**Mesures RGPD appliquées**
- L'heure de départ est arrondie au quart d'heure dès la couche Silver.
- Les pourboires, moyens de paiement et nombres de passagers ne dépassent pas la couche Bronze.
- La recette d'une zone est masquée quand elle repose sur moins de 5 trajets.
- Les trajets individuels reçus en flux sont effacés de Bronze et de la base source après la durée de conservation.
- Ce tableau de bord utilise un compte en lecture seule, limité aux totaux.
""")
    fiches = lire("SELECT * FROM restitution.catalogue")
    tables = fiches["couche"] + "." + fiches["nom"]
    choisie = st.selectbox("Table", sorted(tables.unique()))
    fiche = fiches[tables == choisie]
    infos = fiche.iloc[0]
    st.markdown(f"**{infos['description_table']}**  \n"
                f"Provenance : {infos['provenance']}  \nResponsable : {infos['responsable']}  \n"
                f"Conservation : {infos['conservation']}  \nLignes : {nombre(infos['nb_lignes'])}")
    st.dataframe(fiche[["colonne", "type", "description", "sensible"]], width="stretch", hide_index=True)
