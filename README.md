# Un agent voix et texte sur Kubernetes avec roomkit

Ouvre une conversation dans le navigateur et demande « Sur quel pod tournes-tu ? ». Le modèle appelle l’outil `locate_agent`, qui renvoie le nom du pod où il s’exécute. Pose la question au micro dans le même onglet. Les deux tours partagent la room, son historique et le pool d’exécuteurs Rust.

[Votre agentique cloud native · diapositives HTML](presentation/index.html). Depuis un clone, ouvre ce fichier dans ton navigateur. Les flèches changent de diapositive, **S** affiche le sommaire, **N** les notes et **F** le plein écran. La présentation fonctionne hors ligne. Le lien vers la démo utilise le cluster local.

## Démarrage sur un portable

Il faut Docker avec Buildx, kubectl, OpenSSL et curl. Si k3d est absent, le lanceur télécharge sa version 5.9.0 dans `.tools/` et vérifie son SHA-256. Le générateur de charge utilise `uv`. Depuis un clone du dépôt, lance la commande suivante.

```sh
./demo up
```

Ouvre **http://127.0.0.1:8080**. Le script crée un cluster k3s nommé `roomkit-demo`, construit l’image pour l’architecture de la machine et l’importe dans le cluster. Le premier lancement télécharge les images et compile les dépendances Rust. Les suivantes réutilisent le cache Docker. Le kubeconfig du cluster de démo se trouve dans `.kubeconfig`, ignoré par Git. Les ports 8080 et 3478 doivent être disponibles en local.

Le mode initial **fixture** permet de répéter sans clé et sans facture. Le navigateur, les codecs, les pods, Redis, le moteur roomkit et la boucle d’appel d’outil tournent réellement. Un service local simule les réponses HTTP d’OpenAI. Il vérifie la présence de son dans le WAV reçu, renvoie une question fixe pour le tour vocal et produit une tonalité à 880 Hz en réponse.

## Conversation avec OpenAI

Exporte `OPENAI_API_KEY` dans ton shell, puis relance la commande suivante.

```sh
MODE=openai ./demo up
```

Le lanceur place la clé dans le **Secret Kubernetes `openai`** du namespace `roomkit-demo`. La passerelle et les workers la lisent côté serveur. La ConfigMap `settings` contient les paramètres publics. Le worker utilise `gpt-5.4-mini` par défaut (`CHAT_MODEL` permet de nommer un autre modèle OpenAI avec outils). La passerelle transcrit avec `gpt-transcribe` et fait lire la réponse par `gpt-audio-1.5`. Il faut que la clé ait accès à ces modèles. [Transcription OpenAI](https://developers.openai.com/api/docs/guides/speech-to-text) · [Sortie audio OpenAI](https://developers.openai.com/api/docs/guides/audio-chat-completions)

Dans le navigateur, clique sur **Connecter le micro**, puis **Parler**. Clique sur **Terminer le tour** après ta question. Un tour accepte jusqu’à 20 secondes de parole. La page affiche la transcription, la réponse et l’exécuteur choisi. En mode OpenAI, la voix entendue est synthétique.

## Ce qui change quand on ajoute des pods

```mermaid
flowchart LR
    B[Navigateur] -->|WebSocket · texte et signalisation| G[Passerelles roomkit]
    B -->|WebRTC · relais TURN sur TCP| T[coturn]
    T <-->|SRTP / Opus · réseau des pods| G
    G <-->|tours et résultats| R[(Redis)]
    R <--> W[Pool de TurnExecutor Rust]
    W <-->|génération et appel d’outil| O[OpenAI]
    G <-->|transcription et synthèse| O
```

Une connexion WebSocket crée une room dans la mémoire de sa passerelle. L’offre et la réponse SDP passent sur cette même connexion. WebRTC transporte le son sur une piste Opus bidirectionnelle. Le relais TURN rejoint les adresses privées des pods. En k3d, deux ports TCP publiés sur le loopback donnent accès aux Services Kubernetes.

roomkit conserve le placement d’un agent dans sa room tant que son exécuteur est disponible. Après avoir ajouté des **workers**, ouvre de nouvelles rooms pour voir leur répartition. Ajouter des **passerelles** augmente le nombre de pods pouvant recevoir de nouvelles connexions et sessions média. Une conversation active reste sur sa passerelle. Fermer l’onglet libère la room. Redémarrer une passerelle coupe ses appels et perd leur historique en mémoire.

## Démonstration de charge

Dans un deuxième terminal, depuis le dépôt, observe les pods.

```sh
./demo kube get pods -w
```

Dans un troisième, compare une puis trois répliques sur la même charge.

```sh
uv run scripts/load.py --rooms 40 --concurrency 8 --turns 2 --voice-percent 25
./demo kube scale deployment/worker --replicas=3
./demo kube rollout status deployment/worker
uv run scripts/load.py --rooms 40 --concurrency 8 --turns 2 --voice-percent 25 --min-workers 3
```

Le script ouvre jusqu’à huit conversations simultanées. Sur quarante rooms, dix envoient et reçoivent du son en temps réel avec aiortc. Trente passent par le WebSocket de chat. Le JSON donne le nombre de tours attendus et terminés, les erreurs, les p50/p95/p99 et les tours par worker. Il compte aussi les rooms par passerelle. Le processus retourne un code non nul si une session échoue, si un tour manque ou si le minimum d’exécuteurs n’est pas atteint.

- **Chat** : durée depuis l’envoi du texte jusqu’à la réponse finale de la bonne room.
- **Voix** : durée depuis la fin de parole signalée jusqu’à la réception d’audio audible par le client. Le script attend aussi la fin de la réponse. En répétition, il vérifie la fréquence de la tonalité de retour. La négociation ICE et la durée de la question sont exclues de cette latence.
- **Débit** : tours terminés divisés par la durée totale de l’essai, installation des connexions comprise. Le générateur fonctionne en boucle fermée. Pour chercher la saturation, augmente la concurrence par paliers et observe aussi les ressources du générateur.

Pour une charge intensive reproductible, utilise le mode fixture. En mode OpenAI, le script exige `--live` et les appels sont facturés. Pour tester la voix réelle, fournis un WAV PCM16 mono à 48 kHz avec une question parlée de moins de 19 secondes.

```sh
uv run scripts/load.py --live --rooms 1 --concurrency 1 --turns 1 --voice-percent 100 --wav question.wav
```

Pour montrer l’autoscaling CPU, active le HPA après la comparaison manuelle. Il vise 65 % des demandes CPU du worker, entre une et huit répliques, et dépend de Metrics Server. L’attente d’une API distante peut laisser le CPU bas. Sur scène, le compteur `turns_per_worker` montre directement si les nouvelles répliques ont servi du travail.

```sh
./demo kube apply -f k8s/hpa.yaml
./demo kube get hpa -w
```

Depuis un autre terminal, maintiens une charge texte pendant plusieurs collectes de Metrics Server. Sur le portable de validation (k3s ARM64, VM Docker de 4 vCPU), le HPA est passé de 1 à 4 puis à 6 workers pendant le test. Les 30 000 tours texte ont abouti en 45 s en mode fixture. Le p95 client était de 60 ms. Adapte le nombre de rooms à la vitesse de la machine.

```sh
uv run scripts/load.py --rooms 5000 --concurrency 32 --turns 6 --voice-percent 0
```

Lors de la répétition sur k3s ARM64 en mode fixture, les deux passages mixtes de 40 rooms ont terminé leurs 80 tours, dont 20 vocaux. À trois workers, ils se sont répartis en **28, 26 et 26**. À cette concurrence, les deux passages ont duré environ 8,4 s. Ce profil montre le placement des conversations. Le test soutenu ci-dessus exerce l’autoscaler.

## Autre cluster k3s ou Kubernetes

Utilise une image disponible pour tous les nœuds. Après publication du dépôt sur GitHub, le workflow manuel **Build demo image** peut la construire pour Linux AMD64 et ARM64 et la publier sur GHCR sous le tag `sha-<commit complet>`. Le paquet doit être accessible au cluster. Avec une image déjà publiée, `IMAGE=… ./demo up` saute aussi la compilation locale. [Création d’un cluster k3d](https://k3d.io/stable/usage/commands/k3d_cluster_create/) · [Import d’images k3d](https://k3d.io/stable/usage/commands/k3d_image_import/)

```sh
export KUBECONFIG=/chemin/vers/le/kubeconfig
export IMAGE=ghcr.io/mon-organisation/roomkit-k3s-demo:sha-mon-commit
MODE=openai ./demo deploy
./demo forward
```

`deploy` utilise le contexte Kubernetes courant. Les Services y restent internes. `forward` ouvre l’interface et le relais sur ton poste pour un essai individuel. Pour les essais de charge distants, utilise une liaison stable vers les deux Services. Sur un cluster privé, `./demo nodeports` expose la passerelle sur 30080/TCP et TURN sur 30478/TCP. Un tunnel SSH vers un nœud joignable donne au navigateur la même origine locale :

```sh
ssh -N -L 8080:127.0.0.1:30080 -L 3478:127.0.0.1:30478 utilisateur@noeud
```

Adapte l’adresse de destination à l’IP privée du nœud si ses NodePorts y sont liés. Pour un domaine, termine HTTPS/WSS devant la passerelle et règle `TURN_URL` sur le relais accessible aux clients au déploiement. Cette démo vise un environnement privé. Une ouverture publique avec une clé facturable demande un contrôle d’accès aux sessions et au relais. Le quota OpenAI et le débit de TURN restent partagés entre les pods.

## Fermer la démo

```sh
./demo down
```

Sur un cluster existant, `./demo kube delete namespace roomkit-demo` retire les ressources de la démo si ce namespace lui est réservé.
