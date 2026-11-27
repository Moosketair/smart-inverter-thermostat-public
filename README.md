# Smart Inverter Thermostat

[Français](#français) · [English](#english) · [Changelog](CHANGELOG.md) · [MIT](LICENSE)

## Français

**`0.1.0-alpha.1` — version expérimentale, exclusivement passive.** Malgré son
nom, cette version observe votre PAC air/air inverter ; elle ne la pilote pas.
Elle ne régule pas, n'apprend pas et n'envoie aucune commande aux équipements,
même en cas de panne ou lors du retrait. Elle lit les états Home Assistant (HA)
et publie ses propres capteurs et diagnostics. Aucune télémétrie de
l'intégration. Ne pas installer sur une instance de production.

### Ce que l’alpha fournit

- Configuration et reconfiguration FR/EN : une entité `climate` de la PAC et
  une sonde ambiante indépendante. Puissance électrique, température extérieure
  et référence de température souhaitée sont facultatives.
- Affichage du mode, de l’activité déclarée, de la consigne observée, des
  températures et de la qualité des sources. Un rapport HA ne prouve pas la
  fraîcheur de la mesure physique. La puissance électrique n’est pas la
  puissance thermique et ne permet pas de déduire l’activité du compresseur.
- Historique SQLite local désactivé par défaut : observations brutes et
  agrégats, rétention configurable et bornée par la capacité, import partiel
  de Recorder en lecture seule et exports locaux CSV/JSON paginés. Les exports
  pseudonymisés ne sont pas anonymes ; ne pas partager de lien signé ni de
  diagnostic brut. Recorder peut enregistrer les capteurs SIT selon les
  réglages HA, même lorsque l’historique SIT est désactivé.

### Validations et limites

Le code a été testé avec **HA 2026.11.1 / Python 3.14.10** sur données
synthétiques dans un banc isolé : chargement et cycle de vie, absence de
commandes observée, reprise du stockage, import Recorder, exports HTTP et
téléchargement CSV dans Chromium. **V0.1-C est partielle** : ce banc ne valide
ni l’image officielle Home Assistant Container, ni le parcours complet dans
l’interface HA, ni l’installation via le Marketplace. Les validateurs
officiels HACS et Hassfest n’ont pas été exécutés. Aucune compatibilité
constructeur, économie d’énergie ou durée minimale de rétention n’est garantie.

### Installation depuis une source personnalisée

Uniquement **après publication** et d’abord sur une instance de test isolée.
Utiliser HA **2026.11.1 ou ultérieur** ; seule `2026.11.1` est la version de
référence testée. Installer sous un compte administrateur HA. Si le domaine
est déjà installé depuis une autre source, ne pas superposer les deux copies.
Ne pas modifier les thermostats ou automatisations existants.

1. Sauvegarder HA, y compris sa configuration, ses données et sa version
   précédente de l’intégration le cas échéant. Vérifier que la restauration
   est possible.
2. Ouvrir **Paramètres → Marketplace → Ajouter depuis un lien**. Lire et
   accepter l’avertissement du Marketplace, puis connecter GitHub si demandé.
3. Entrer `Moosketair/smart-inverter-thermostat-public`, puis **Ajouter**.
   Si le type est demandé, sélectionner **Intégration**.
4. Ouvrir la fiche et vérifier la version ou le commit affiché avant
   d’installer. Sans release GitHub, le Marketplace installe depuis la branche
   par défaut et peut afficher un hash ; vérifier soi-même le minimum HA.
   Suivre la réparation de redémarrage si elle apparaît.
5. Dans **Paramètres → Appareils et services**, ajouter **Smart Inverter
   Thermostat** si l’assistant ne s’est pas ouvert. Sélectionner les deux
   sources obligatoires. Laisser l’historique désactivé et ne pas importer
   Recorder au premier essai.

Le dépôt est destiné à l’ajout par lien ; aucune candidature au catalogue
officiel avant la V1.0. Une première installation sur une instance réelle,
si elle est autorisée séparément, est un pilote progressif effectué manuellement
par le responsable, après sauvegarde. Ce guide ne l’autorise pas.

### Arrêt et retour arrière

Désactiver l’entrée pour arrêter l’observation. Avant de retirer l’entrée,
exporter ou sauvegarder l’historique à conserver ; si son effacement est
voulu, le confirmer depuis les options **avant** le retrait. Retirer l’entrée
seule ne supprime pas l’historique. Désinstaller ensuite l’intégration dans le
Marketplace et redémarrer si HA le demande. Pour revenir à une version
antérieure, restaurer ensemble le code et les données compatibles depuis la
sauvegarde ; ne pas faire ouvrir une base plus récente par une ancienne version.

## English

**`0.1.0-alpha.1` — experimental and strictly passive.** Despite the name, this
version observes your inverter air-to-air heat pump; it does not control it.
It does not regulate, learn, or send equipment commands, even on failure or
removal. It reads Home Assistant (HA) states and exposes its own sensors and
diagnostics. The integration sends no telemetry. Do not install it on a
production instance.

### What this alpha provides

- English and French setup and reconfiguration: a native heat pump `climate`
  entity and an independent room temperature sensor. Electrical power,
  outdoor temperature, and a desired-temperature reference are optional.
- Reported mode, activity, observed setpoint, temperatures, and source quality.
  An HA report does not prove a fresh physical measurement. Electrical power
  is not heat output and does not establish compressor activity.
- Opt-in local SQLite history: raw observations and aggregates, configurable
  retention subject to capacity, partial read-only Recorder import, and
  paginated local CSV/JSON exports. Pseudonymized exports are not anonymous.
  Do not share signed links or raw diagnostics. HA Recorder may store SIT
  sensor states according to its configuration even with SIT history off.

### Validation and limitations

The code was tested on **HA 2026.11.1 / Python 3.14.10** with synthetic data
in an isolated test bench: loading and lifecycle, observed absence of commands,
storage recovery, Recorder import, HTTP exports, and CSV download in Chromium.
**V0.1-C is only partially validated.** The official Home Assistant Container
image, the complete HA frontend flow, and installation via the Marketplace
were not validated. The official HACS and Hassfest checks have not been run.
No equipment compatibility, energy savings, or minimum retention is guaranteed.

### Install from a custom repository

Only **after publication**, and start on an isolated test instance. Use HA
**2026.11.1 or later**; `2026.11.1` is the only tested HA reference version.
Use an HA administrator account. If the same domain is already installed from
another source, do not install over that copy. Leave existing thermostats and
automations unchanged.

1. Back up HA, including configuration, data, and the previous integration
   version if applicable. Verify that the backup can be restored.
2. Open **Settings → Marketplace → Add from link**. Read and accept the
   Marketplace warning and connect GitHub if prompted.
3. Enter `Moosketair/smart-inverter-thermostat-public`, then select **Add**.
   If asked for a type, select **Integration**.
4. Open the repository page and verify the version or commit before
   installing. Without a GitHub release, the Marketplace installs from the
   default branch and may show a commit hash; check the HA minimum yourself.
   Follow the restart repair if shown.
5. If the setup flow does not open, go to **Settings → Devices & services**
   and add **Smart Inverter Thermostat**. Select the two required sources.
   Start with history off and do not import Recorder data.

The repository is meant to be added from a link. No submission to the official
catalog before V1.0. Any first installation on a real instance is a gradual
pilot, performed manually by the maintainer after a backup and separate
approval. This guide does not authorize it.

### Stop and roll back

Disable the integration entry to stop observation. Before removing the entry,
export or back up any history you want to keep. To erase it, use the confirmed
history deletion in the integration options **before** removing the entry.
Removing the entry alone does not erase history. Then uninstall the
integration from the Marketplace and restart if HA asks you to. To roll back,
restore the matching integration files and data from the backup together; do
not open a newer database with older code.
