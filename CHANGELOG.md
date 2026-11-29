# Changelog / Journal des changements

## 0.1.0-alpha.2

### Français

- Icônes de l’intégration fournies aux formats 256 et 512 px.
- Import Recorder en lecture seule : meilleur signalement des interruptions,
  acquittement transactionnel et pause en cas de compteur contesté.
- Délais de fraîcheur indépendants ; conservation du délai global alpha.1
  pour les sources déjà configurées. La fraîcheur est celle du rapport HA.
- Observation passive des chauffages complémentaires déclarés, transitions
  et agrégats horaires de température locale et puissance électrique.
- Menus administrateur et diagnostics FR/EN : résumé d’import et de stockage,
  maintenance séparée, nom modifiable sans recréer l’entrée.
- Découverte des modes de ventilation et de balayage déclarés ; capteurs
  conditionnels et historique catégoriel, sans retour physique ni commande.
- Export JSON/CSV paginé : révision 5 sans réglages d’air, révision 6 lorsqu’ils
  sont sélectionnés. Voir la [mise à jour et le retour arrière](README.md#mise-à-jour-depuis-alpha1-et-retour-arrière)
  et les validations restantes. Aucun pilotage ni apprentissage.

### English

- Bundled integration icons at 256 and 512 px.
- Read-only Recorder import: clearer interruption diagnostics, transactional
  checkpoint acknowledgement, and a pause for conflicting meter ownership.
- Independent freshness limits carry forward the alpha.1 global limit for
  configured sources. Freshness describes HA reports, not physical readings.
- Passive supplementary heater observations and transitions; hourly local
  temperature and electrical power aggregates.
- Bilingual admin menus and diagnostics: import/storage summaries, separate
  maintenance, and optional renaming without recreating the entry.
- Discover declared fan and swing modes, with conditional sensors and
  categorical history. No physical feedback or equipment commands.
- Paged JSON/CSV export: revision 5 without airflow settings, revision 6 when
  selected. See [update and rollback](README.md#update-from-alpha1-and-roll-back)
  and remaining validation. No equipment control or learning.

## 0.1.0-alpha.1

### Français

- Première distribution expérimentale proposée : observation passive de la
  PAC et de ses sources HA, configuration FR/EN et diagnostics.
- Historique local facultatif, import partiel de Recorder en lecture seule,
  rétention bornée et export CSV/JSON paginé.
- Aucun contrôle, régulation ou apprentissage. Validation V0.1-C partielle ;
  voir les limites et précautions dans le [README](README.md).

### English

- Proposed first experimental distribution: passive observation of the heat
  pump and its HA sources, bilingual setup, and diagnostics.
- Optional local history, partial read-only Recorder import, bounded
  retention, and paginated CSV/JSON export.
- No equipment control, regulation, or learning. V0.1-C is only partially
  validated; see the [README](README.md) for limitations and precautions.
