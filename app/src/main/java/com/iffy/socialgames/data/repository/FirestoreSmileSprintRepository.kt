package com.iffy.socialgames.data.repository

import com.google.firebase.firestore.DocumentSnapshot
import com.google.firebase.firestore.FieldValue
import com.google.firebase.firestore.FirebaseFirestore
import com.google.firebase.firestore.Query
import com.iffy.socialgames.domain.model.NotificationType
import com.iffy.socialgames.domain.model.SmileSprintGame
import com.iffy.socialgames.domain.repository.SmileSprintRepository
import com.iffy.socialgames.games.smilesprint.SmileFriendMatch
import com.iffy.socialgames.games.smilesprint.SmileMatchStatus
import com.iffy.socialgames.games.smilesprint.SmileSprintFriendLogic
import com.iffy.socialgames.games.smilesprint.SmileSubmitResult
import com.iffy.socialgames.games.smilesprint.SmileTarget
import java.util.concurrent.ConcurrentHashMap
import kotlinx.coroutines.channels.awaitClose
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.callbackFlow
import kotlinx.coroutines.launch
import kotlinx.coroutines.tasks.await

/**
 * Smile Sprint phase — Firestore Smile Sprint matches.
 *
 * Answers run in a transaction that reads the match document
 * fresh and computes the transition with the pure oracle
 * ([SmileSprintFriendLogic.submit]); the security rules
 * independently recompute the round's target from the shared
 * deterministic formula (`(round * 3 + 1) % 4` over the four
 * symbols — the Snakes & Ladders precedent: one formula in the
 * client and in the rules) and validate the submitted symbol,
 * the score consequence, the round advance, the turn flip and
 * the finish — so a tampered client cannot invent a point.
 *
 * Points are NOT settled by the finishing write (the Connect
 * Four lesson: a finishing batch that also settles stats cannot
 * fit the rules' expression budget). Instead, whenever a
 * finished match is observed, this repository CLAIMS the points
 * in separate small writes against each player's
 * `ssstats/{uid}` document: exactly one counter +1 and the
 * gameId appended to `settledGames`, which the ssstats rule
 * proves against the finished game document (winner: ssW,
 * loser: ssL, draw: ssD for both). Claims are idempotent —
 * `settledGames` makes a second claim for the same game fail
 * the rules, and that failure is ignored — and best-effort:
 * claim errors are never surfaced.
 */
class FirestoreSmileSprintRepository(
    private val db: FirebaseFirestore = FirebaseFirestore.getInstance()
) : SmileSprintRepository {

    private val games get() = db.collection("smileSprintGames")
    private val ssstats get() = db.collection("ssstats")

    /**
     * "gameId:playerUid" pairs this process has already claimed
     * (or found claimed), so repeated snapshots of the same
     * finished game do not re-issue the writes. Failed attempts
     * are NOT recorded — a later snapshot retries them, which is
     * what lets a claim land once the other player's client has
     * created their ssstats document.
     */
    private val claimedInProcess: MutableSet<String> =
        ConcurrentHashMap.newKeySet()

    override suspend fun createChallenge(myUid: String, friendUid: String): String {
        val ref = games.document()
        ref.set(
            mapOf(
                "gameType" to "smileSprint",
                "players" to listOf(myUid, friendUid),
                "scores" to listOf(0, 0),
                "round" to 0,
                "turn" to myUid,
                "target" to SmileTarget.STAR.name,
                "lastTarget" to "",
                "lastActionBy" to "",
                "status" to "pending",
                "winner" to "",
                "matchNo" to 1,
                "createdAt" to FieldValue.serverTimestamp(),
                "updatedAt" to FieldValue.serverTimestamp()
            )
        ).await()
        // Notifications phase: tell the challenged friend (best-effort;
        // the rules accept it because the pending challenge now exists).
        NotificationWrites.sendBestEffort(
            db, friendUid, NotificationType.GAME_CHALLENGE, myUid, ref.id
        )
        return ref.id
    }

    override fun observeMyGames(uid: String): Flow<List<SmileSprintGame>> = callbackFlow {
        // Server-side ordering, so the 100 documents are the LATEST
        // 100. Needs the composite index declared in
        // firestore.indexes.json (players array-contains + updatedAt
        // desc) for smileSprintGames.
        val registration = games
            .whereArrayContains("players", uid)
            .orderBy("updatedAt", Query.Direction.DESCENDING)
            .limit(100)
            .addSnapshotListener { snapshot, error ->
                if (error != null) {
                    close(error)
                    return@addSnapshotListener
                }
                if (snapshot == null) return@addSnapshotListener
                val myGames = snapshot.documents.map { it.toGame() }
                    .sortedByDescending { it.updatedAtMillis }
                trySend(myGames)
                // Claim-based settlement: any finished game in the
                // list earns claim attempts for both players'
                // ssstats docs.
                for (game in myGames) {
                    if (game.status == "finished") {
                        launch { attemptClaims(game) }
                    }
                }
            }
        awaitClose { registration.remove() }
    }

    override fun observeGame(gameId: String): Flow<SmileSprintGame?> = callbackFlow {
        val registration = games.document(gameId).addSnapshotListener { snapshot, error ->
            if (error != null) {
                close(error)
                return@addSnapshotListener
            }
            if (snapshot == null || !snapshot.exists()) {
                trySend(null)
                return@addSnapshotListener
            }
            val game = snapshot.toGame()
            trySend(game)
            if (game.status == "finished") {
                launch { attemptClaims(game) }
            }
        }
        awaitClose { registration.remove() }
    }

    override suspend fun acceptGame(game: SmileSprintGame) {
        games.document(game.gameId).update(
            mapOf(
                "status" to "active",
                "updatedAt" to FieldValue.serverTimestamp()
            )
        ).await()
    }

    override suspend fun declineGame(game: SmileSprintGame) {
        games.document(game.gameId).update(
            mapOf("status" to "declined", "updatedAt" to FieldValue.serverTimestamp())
        ).await()
    }

    override suspend fun cancelGame(game: SmileSprintGame) {
        games.document(game.gameId).delete().await()
    }

    override suspend fun submitTarget(
        gameId: String,
        myUid: String,
        target: SmileTarget,
        expectedRound: Int
    ) {
        val gameRef = games.document(gameId)
        // A transaction, so the answer is always computed from
        // the freshest stored state — never from cached UI
        // state. If the state changed since the screen loaded,
        // the oracle rejects the tap (wrong turn / stale round)
        // and the write fails safely; it can never apply the
        // same answer twice.
        db.runTransaction { transaction ->
            val current = transaction.get(gameRef).toSmileFriendMatch()
            val next = when (
                val result = SmileSprintFriendLogic.submit(current, myUid, target, expectedRound)
            ) {
                is SmileSubmitResult.Accepted -> result.match
                else -> throw IllegalStateException("That answer is not available right now")
            }
            // The finishing write touches the game document ONLY:
            // points are claimed afterwards, when the finished
            // game is observed — see attemptClaims.
            transaction.update(
                gameRef,
                mapOf(
                    "scores" to next.scores,
                    "round" to next.round,
                    "turn" to next.turn,
                    "target" to next.target.name,
                    "lastTarget" to (next.lastTarget?.name ?: ""),
                    "lastActionBy" to next.lastActionBy,
                    "status" to next.status.name.lowercase(),
                    "winner" to next.winner,
                    "updatedAt" to FieldValue.serverTimestamp()
                )
            )
            null
        }.await()
    }

    override suspend fun rematch(game: SmileSprintGame, myUid: String) {
        val other = game.otherUid(myUid)
        games.document(game.gameId).update(
            mapOf(
                // The initiator becomes players[0] of the new epoch;
                // bumping matchNo marks it. createdAt is NOT written:
                // the rematch preserves the original (house
                // convention), and the rules pin it on every update.
                "players" to listOf(myUid, other),
                "scores" to listOf(0, 0),
                "round" to 0,
                "turn" to myUid,
                "target" to SmileTarget.STAR.name,
                "lastTarget" to "",
                "lastActionBy" to "",
                "status" to "pending",
                "winner" to "",
                "matchNo" to game.matchNo + 1,
                "updatedAt" to FieldValue.serverTimestamp()
            )
        ).await()
    }

    /**
     * Claim-based settlement: attempt the ssstats claim for BOTH
     * players of a finished game. The winner's client settles the
     * loser's ssL as well as its own ssW (the rules allow either
     * player of the game to submit a claim), and both clients
     * racing the same claim is harmless — the loser's duplicate
     * simply fails the rules and is ignored. Strictly
     * best-effort: nothing here may surface an error.
     */
    private suspend fun attemptClaims(game: SmileSprintGame) {
        for (playerUid in game.players) {
            val key = "${game.gameId}:$playerUid"
            if (key in claimedInProcess) continue
            try {
                if (claimFor(game, playerUid)) {
                    claimedInProcess += key
                }
            } catch (e: Exception) {
                // Silent by design — a later snapshot retries.
            }
        }
    }

    /**
     * One player's claim for one finished game. Returns true when
     * the game is settled for that player (including "already
     * settled"), false when there is nothing to claim. Throws on
     * a failed write; the caller swallows it.
     *
     * The write itself is exactly the ssstats claim shape: the
     * outcome's counter +1 via FieldValue.increment(), and the
     * gameId appended to settledGames via FieldValue.arrayUnion()
     * (which appends only when absent — a duplicate claim's list
     * does not grow, so the rules deny its counter increment).
     */
    private suspend fun claimFor(game: SmileSprintGame, playerUid: String): Boolean {
        val counter = when {
            game.winner == "draw" -> "ssD"
            game.winner == playerUid -> "ssW"
            game.winner.isNotEmpty() -> "ssL"
            else -> return false
        }
        val ref = ssstats.document(playerUid)
        var snapshot = ref.get().await()
        if (!snapshot.exists()) {
            // Only the doc's owner can create it (rules); for the
            // other player this set() fails and is swallowed by
            // the caller — that player's own client creates the
            // document when it next observes the finish.
            ref.set(
                mapOf(
                    "uid" to playerUid,
                    "ssW" to 0,
                    "ssL" to 0,
                    "ssD" to 0,
                    "settledGames" to emptyList<String>(),
                    "updatedAt" to FieldValue.serverTimestamp()
                )
            ).await()
            snapshot = ref.get().await()
        }
        val settled = (snapshot.get("settledGames") as? List<*>)
            ?.mapNotNull { it as? String } ?: emptyList()
        if (game.gameId in settled) return true
        ref.update(
            mapOf(
                counter to FieldValue.increment(1),
                "settledGames" to FieldValue.arrayUnion(game.gameId),
                "updatedAt" to FieldValue.serverTimestamp()
            )
        ).await()
        return true
    }

    private fun DocumentSnapshot.toGame(): SmileSprintGame = SmileSprintGame(
        gameId = id,
        players = (get("players") as? List<String>) ?: emptyList(),
        scores = (get("scores") as? List<*>)?.mapNotNull {
            (it as? Number)?.toInt()
        } ?: listOf(0, 0),
        round = (getLong("round") ?: 0L).toInt(),
        turn = getString("turn") ?: "",
        target = getString("target") ?: SmileTarget.STAR.name,
        lastTarget = getString("lastTarget") ?: "",
        lastActionBy = getString("lastActionBy") ?: "",
        status = getString("status") ?: "",
        winner = getString("winner") ?: "",
        // A missing legacy matchNo is epoch 1, never 2.
        matchNo = SmileFriendMatch.effectiveMatchNo(get("matchNo")),
        createdAtMillis = getTimestamp("createdAt")?.toDate()?.time ?: 0L,
        updatedAtMillis = getTimestamp("updatedAt")?.toDate()?.time ?: 0L
    )

    private fun DocumentSnapshot.toSmileFriendMatch(): SmileFriendMatch = SmileFriendMatch(
        gameId = id,
        players = (get("players") as? List<String>) ?: emptyList(),
        status = SmileMatchStatus.valueOf((getString("status") ?: "pending").uppercase()),
        scores = (get("scores") as? List<*>)?.mapNotNull {
            (it as? Number)?.toInt()
        } ?: listOf(0, 0),
        round = (getLong("round") ?: 0L).toInt(),
        turn = getString("turn") ?: "",
        target = decodeTarget(getString("target")),
        lastTarget = getString("lastTarget")?.takeIf { it.isNotEmpty() }?.let { decodeTarget(it) },
        lastActionBy = getString("lastActionBy") ?: "",
        winner = getString("winner") ?: "",
        matchNo = SmileFriendMatch.effectiveMatchNo(get("matchNo")),
        createdAt = getTimestamp("createdAt"),
        updatedAt = getTimestamp("updatedAt")
    )

    private fun decodeTarget(name: String?): SmileTarget =
        SmileTarget.entries.firstOrNull { it.name == name } ?: SmileTarget.STAR
}
