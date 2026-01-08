/**
 * I acknowledge the use of ChatGPT (https://chat.openai.com/)
 * to assist with idea and refine my Flappy Birb code.
 *
 * All submitted code was written by me, modified to match my design,
 * and verified by me through testing.
 *
 */

import "./style.css";

import {
    Observable,
    ReplaySubject,
    catchError,
    filter,
    fromEvent,
    interval,
    map,
    scan,
    switchMap,
    take,
    merge,
    mergeMap,
    from,
    tap,
    takeUntil,
    zip,
    withLatestFrom,
    share,
    startWith,
    shareReplay,
} from "rxjs";
import { fromFetch } from "rxjs/fetch";

/** Constants */

const Viewport = {
    CANVAS_WIDTH: 600,
    CANVAS_HEIGHT: 400,
} as const;

const Birb = {
    WIDTH: 42,
    HEIGHT: 30,
    X: 180,
} as const;

const Constants = {
    PIPE_WIDTH: 50,
    TICK_RATE_MS: 16, // 62.5 fps ~~ 60 FPS
    PIPE_SPEED: 0.5 * Viewport.CANVAS_WIDTH,
    TRACE_BUFFER: 3000, // 48-50 seconds at 60 fps
} as const;

const BirbMotion = {
    GRAVITY: 1600,
    FLAP_BIRB: -400,
} as const;

const RNG = {
    M: 0x80000000, // 2^31
    A: 1103515245,
    C: 12345,
} as const;

// User input

type Key = "Space" | "Escape";

// Pipe csv
type PipeMap = Readonly<{ gapY: number; gapHeight: number; time: number }>;
type Pipe = Readonly<{
    id: number;
    x: number;
    gapY: number;
    gapHeight: number;
    time: number;
    scored: boolean;
    fouled: boolean;
}>;

// State processing

type State = Readonly<{
    gameEnd: boolean;
    gameWin: boolean;
    paused: boolean;
    isColliding: boolean;
    birbPos: number;
    velocityBirbY: number;
    lives: number;
    score: number;
    pipes: ReadonlyArray<Pipe>;
    totalPipes: number;
    nextPipeId: number;
    generatedPipes: number;
    rngSeed: number;
}>;

const initialState: State = {
    gameEnd: false,
    gameWin: false,
    paused: false,
    isColliding: false,
    birbPos: Viewport.CANVAS_HEIGHT / 2,
    velocityBirbY: 0,
    lives: 3,
    score: 0,
    pipes: [],
    totalPipes: 0,
    nextPipeId: 0,
    generatedPipes: 0,
    rngSeed: 1234,
};

// Function (Physics and collision helpers)

/**
 * The type bounds of the birb image at given y-position (centered)
 */
type BirbBounds = {
    left: number;
    right: number;
    top: number;
    bottom: number;
};

/**
 * Determine the birb bounds for current vertical centre position.
 */
const birbBounds = (yPos: number): BirbBounds => ({
    left: Birb.X,
    right: Birb.X + Birb.WIDTH,
    top: yPos - Birb.HEIGHT / 2,
    bottom: yPos + Birb.HEIGHT / 2,
});

/**
 * Check if the birb hits the viewport bounds and clamps position
 */
const hitBound = (y: number) => {
    // Prevent move over the viewport
    const boundTop = Birb.HEIGHT / 2,
        boundBottom = Viewport.CANVAS_HEIGHT - Birb.HEIGHT / 2,
        // Check collision
        yPos = y < boundTop ? boundTop : y > boundBottom ? boundBottom : y,
        hitBoundTop = yPos === boundTop,
        hitBoundBottom = yPos === boundBottom;

    return { y: yPos, hitTop: hitBoundTop, hitBottom: hitBoundBottom };
};

/**
 * Pipe obstacle for collision checking method.
 */
type PipeObstacle = {
    left: number;
    right: number;
    gapTop: number;
    gapBottom: number;
    pipe: Pipe;
};

/**
 * Set the pipe object with collision bound
 */
const pipeObstacle = (p: Pipe): PipeObstacle => ({
    left: p.x,
    right: p.x + Constants.PIPE_WIDTH,
    gapTop: p.gapY - p.gapHeight / 2,
    gapBottom: p.gapY + p.gapHeight / 2,
    pipe: p,
});

/**
 * Moves all pipes horizontally depend on 'dt' (seconds)
 */
const pipesMove = (pipes: ReadonlyArray<Pipe>, dt: number) =>
    pipes.map(pipe => ({ ...pipe, x: pipe.x - Constants.PIPE_SPEED * dt }));

/**
 * Check collision between the birb and a pipe,
 * if have collision, means foul which cannot getScore,
 * otherwise getScore and updates scoring.
 */
const pipeCollision = (birb: BirbBounds, p: PipeObstacle) => {
    // Across the pipe gap
    const inGap = birb.right > p.left && birb.left < p.right,
        hitTopGap = inGap && birb.top < p.gapTop,
        hitBottomGap = inGap && birb.bottom > p.gapBottom,
        // Check foul in game (hit pipe)
        gameFoul = hitTopGap || hitBottomGap,
        foul = gameFoul && !p.pipe.fouled,
        fouled = gameFoul || p.pipe.fouled,
        // Only get score when there is no foul and cross
        getScore = !p.pipe.scored && birb.right >= p.right && !fouled,
        crossed = { ...p.pipe, scored: p.pipe.scored || getScore, fouled };

    return {
        gameFoul,
        foul,
        hitTopGap,
        hitBottomGap,
        score: getScore,
        crossPipe: crossed,
    };
};

/**
 * Removes pipes that have moved off the viewport
 */
const removeOffscreenPipe = (pipes: ReadonlyArray<Pipe>) =>
    pipes.filter(p => p.x > -Constants.PIPE_WIDTH);

/**
 * A random number generator which provides two pure functions
 * `hash` and `scale`. Call `hash` repeatedly to generate the
 * sequence of hashes.
 */
const hash = (seed: number): number => (RNG.A * seed + RNG.C) % RNG.M;

const scale = (hash: number): number => (2 * hash) / (RNG.M - 1) - 1;

const rng = (seed: number) => {
    const nextSeed = hash(seed),
        range = (scale(nextSeed) + 1) / 2;
    return { seed: nextSeed, range };
};

const randomBounce = (seed: number, min = 400, max = 700) => {
    const { seed: nextSeed, range } = rng(seed),
        mag = min + (max - min) * range;
    return { nextSeed, upVy: -mag, downVy: mag / 2 };
};

/**
 * Updates the state by proceeding with one time step.
 *
 * @param s Current state
 * @returns Updated state
 */
const tick = (s: State): State => {
    // Stop when game over and win
    if (s.gameEnd || s.gameWin || s.paused) {
        return s;
    }

    // Game physics
    const dt = Constants.TICK_RATE_MS / 1000,
        vyFall = s.velocityBirbY + BirbMotion.GRAVITY * dt,
        y = s.birbPos + vyFall * dt,
        // hit viewport top/bottom
        { y: yPos, hitTop, hitBottom } = hitBound(y),
        birbObject = birbBounds(yPos),
        // Move pipe to the viewport
        movePipes = pipesMove(s.pipes, dt),
        result = movePipes.map(pipe =>
            pipeCollision(birbObject, pipeObstacle(pipe)),
        ),
        // Check foul and score
        hit = result.some(birb => birb.gameFoul),
        hitTopPipe = result.some(birb => birb.hitTopGap),
        hitBottomPipe = result.some(birb => birb.hitBottomGap),
        foul = result.some(birb => birb.foul),
        point = result.filter(user => user.score).length,
        // Only reduce 1 live when hit pipe
        hittingBound = hitBottom || hitTop,
        colliding = hittingBound || hit,
        justCollided = (hittingBound && !s.isColliding) || foul,
        // velocity after hit bound
        { nextSeed: seedAfterBounce, upVy, downVy } = randomBounce(s.rngSeed),
        vyAfterCollision = justCollided
            ? hitTop || hitTopPipe
                ? downVy
                : hitBottom || hitBottomPipe
                  ? upVy
                  : vyFall
            : vyFall,
        // Check successful cross pipe or not
        crossed = result.map(pipe => pipe.crossPipe),
        // Check how many pipe on screen
        onScreenPipes = removeOffscreenPipe(crossed),
        // Win when fulfill all requirement
        win =
            s.generatedPipes === s.totalPipes &&
            onScreenPipes.length === 0 &&
            s.lives > 0,
        // Update lives and score
        livesLeft = justCollided ? s.lives - 1 : s.lives,
        endGame = livesLeft <= 0;

    return {
        ...s,
        velocityBirbY: endGame ? 0 : vyAfterCollision,
        birbPos: yPos,
        lives: livesLeft,
        gameEnd: endGame || s.gameEnd,
        gameWin: win,
        pipes: onScreenPipes,
        isColliding: colliding,
        score: s.score + point,
        rngSeed: justCollided ? seedAfterBounce : s.rngSeed,
    };
};

/**
 * Parses the map.csv file that containing the information of pipe.
 * Converts relative value to absolute pixel coordinates
 */
const pipeCsv = (text: string): ReadonlyArray<PipeMap> =>
    text
        .trim()
        .split(/\n/)
        .slice(1)
        .map(row => {
            const [gapY, gapHeight, time] = row.split(",").map(Number);
            return { gapY, gapHeight, time };
        })
        .map(({ gapY, gapHeight, time }) => ({
            gapY: gapY * Viewport.CANVAS_HEIGHT,
            gapHeight: gapHeight * Viewport.CANVAS_HEIGHT,
            time,
        }));

// Rendering (side effects)

/**
 * Brings an SVG element to the foreground.
 * @param elem SVG element to bring to the foreground
 */
const bringToForeground = (elem: SVGElement): void => {
    elem.parentNode?.appendChild(elem);
};

/**
 * Displays a SVG element on the canvas. Brings to foreground.
 * @param elem SVG element to display
 */
const show = (elem: SVGElement): void => {
    elem.setAttribute("visibility", "visible");
    bringToForeground(elem);
};

/**
 * Hides a SVG element on the canvas.
 * @param elem SVG element to hide
 */
const hide = (elem: SVGElement): void => {
    elem.setAttribute("visibility", "hidden");
};

/**
 * Creates an SVG element with the given properties.
 *
 * See https://developer.mozilla.org/en-US/docs/Web/SVG/Element for valid
 * element names and properties.
 *
 * @param namespace Namespace of the SVG element
 * @param name SVGElement name
 * @param props Properties to set on the SVG element
 * @returns SVG element
 */
const createSvgElement = (
    namespace: string | null,
    name: string,
    props: Record<string, string> = {},
): SVGElement => {
    const elem = document.createElementNS(namespace, name) as SVGElement;
    Object.entries(props).forEach(([k, v]) => elem.setAttribute(k, v));
    return elem;
};

const render = (): ((s: State) => void) => {
    // Canvas elements
    const gameOver = document.querySelector("#gameOver") as SVGElement,
        gameFinish = document.querySelector("#win") as SVGElement,
        restart = document.querySelector("#restart") as SVGElement,
        pause = document.querySelector("#pause") as SVGElement,
        resume = document.querySelector("#resume") as SVGElement,
        // Text fields
        livesText = document.querySelector("#livesText") as HTMLElement,
        scoreText = document.querySelector("#scoreText") as HTMLElement,
        svg = document.querySelector("#svgCanvas") as SVGSVGElement,
        birbImg = document.querySelector("#bird") as SVGImageElement,
        // Pipe
        pipesSpawn = document.querySelector("#pipes") as SVGElement;

    /**
     * Creates SVG elements for a pipe obstacle
     * @param p Pipe data to render
     * @returns Array of pipe that containing bottom and top segments
     */
    const createPipes = (p: Pipe): SVGElement => {
        const svgPipes = createSvgElement(svg.namespaceURI, "g", {
                id: `pipe-${p.id}`,
                class: "pipe",
            }) as SVGElement,
            topGap = p.gapY - p.gapHeight / 2,
            topH = topGap < 0 ? 0 : topGap,
            bottomGap = p.gapY + p.gapHeight / 2,
            bottomY =
                bottomGap > Viewport.CANVAS_HEIGHT
                    ? Viewport.CANVAS_HEIGHT
                    : bottomGap,
            bottom = Viewport.CANVAS_HEIGHT - bottomY,
            bottomH = bottom < 0 ? 0 : bottom,
            // Top pipe
            pipeTop = createSvgElement(svg.namespaceURI, "rect", {
                x: "0",
                y: "0",
                width: String(Constants.PIPE_WIDTH),
                height: String(topH),
                fill: "green",
            }),
            // Bottom pipe
            pipeBottom = createSvgElement(svg.namespaceURI, "rect", {
                x: "0",
                y: String(bottomY),
                width: String(Constants.PIPE_WIDTH),
                height: String(bottomH),
                fill: "green",
            });

        svgPipes.appendChild(pipeTop);
        svgPipes.appendChild(pipeBottom);
        pipesSpawn.appendChild(svgPipes);
        return svgPipes;
    };

    /**
     * Ensure an SVG element exists for a pipe id or create if missing
     * @param p Pipe to ensure exists
     * @returns Pipe SVG element
     */
    const ensurePipeId = (p: Pipe): SVGElement => {
        const pipesId = document.getElementById(
            `pipe-${p.id}`,
        ) as SVGElement | null;
        return pipesId ?? createPipes(p);
    };

    svg.setAttribute(
        "viewBox",
        `0 0 ${Viewport.CANVAS_WIDTH} ${Viewport.CANVAS_HEIGHT}`,
    );

    /**
     * Renders the current state to the canvas.
     *
     * In MVC terms, this updates the View using the Model.
     *
     * @param s Current state
     */
    return (s: State) => {
        // Add birb to the main grid canvas
        // Update birb position
        const birbY = s.birbPos - Birb.HEIGHT / 2;

        birbImg.setAttribute("y", birbY.toString());

        // Show current lives and score
        livesText.innerHTML = String(s.lives);
        scoreText.innerHTML = String(s.score);

        // Show game over and restart button
        restart.setAttribute(
            "visibility",
            s.gameEnd || s.gameWin ? "visible" : "hidden",
        );
        gameOver.setAttribute("visibility", s.gameEnd ? "visible" : "hidden");

        // Show winning message when fulfill win requirement
        gameFinish.setAttribute("visibility", s.gameWin ? "visible" : "hidden");

        // Pause/Resume
        pause.setAttribute("visibility", s.paused ? "visible" : "hidden");

        resume.setAttribute(
            "visibility",
            s.paused && !s.gameWin && !s.gameEnd ? "visible" : "hidden",
        );

        // Create/Update pipes
        // Set all pipes as not present initially
        Array.from(pipesSpawn.children).forEach(id =>
            id.setAttribute("id-present", "0"),
        );

        // Create or update pipes that should be visible
        s.pipes.forEach(pipe => {
            const pipeID = ensurePipeId(pipe);
            pipeID.setAttribute("transform", `translate(${pipe.x}, 0)`);
            pipeID.setAttribute("id-present", "1");
        });

        // Remove pipes according id that showed
        Array.from(pipesSpawn.children).forEach(id => {
            if (id.getAttribute("id-present") !== "1") {
                id.remove();
            }
        });
    };
};

/**
 * Creates the main game observable that manages state updates
 */
export const state$ = (
    csvContents: string,
    resumeClick$: Observable<MouseEvent>,
): Observable<State> => {
    /** User input */
    /**
     * Keyboard event stream
     */
    const key$ = fromEvent<KeyboardEvent>(document, "keydown");

    /**
     * Filters keyboard events for specific key and prevent repeat ("space")
     */
    const fromKey = (keyCode: Key) =>
        key$.pipe(
            filter(({ code }) => code === keyCode),
            filter(({ repeat }) => !repeat),
        );

    /**
     * Game tick observable that emits state update functions
     * at fixed rate
     */
    const tick$ = interval(Constants.TICK_RATE_MS).pipe(
        map(
            () =>
                (s: State): State =>
                    tick(s),
        ),
    );

    /**
     * Flap action observable that applies upward velocity
     * when user press the spacebar
     */
    const flap$ = fromKey("Space").pipe(
        map(
            () =>
                (s: State): State =>
                    s.gameEnd || s.gameWin || s.paused
                        ? s
                        : {
                              ...s,
                              velocityBirbY: BirbMotion.FLAP_BIRB,
                          },
        ),
    );

    /**
     * Pause/Resume
     */
    const pause$ = fromKey("Escape").pipe(
        map(
            () => (s: State) =>
                s.gameWin || s.gameEnd
                    ? s
                    : {
                          ...s,
                          paused: true,
                      },
        ),
    );

    const resume$ = resumeClick$.pipe(
        map(
            () => (s: State) =>
                s.gameWin || s.gameEnd
                    ? s
                    : {
                          ...s,
                          paused: false,
                      },
        ),
    );

    // Only pause when these two condition meet
    const pauseFlag$ = merge(
        pause$.pipe(map(() => true)),
        resumeClick$.pipe(map(() => false)),
    ).pipe(startWith(false), shareReplay(1));

    // Time when not paused
    // Ensure scheduled pipe generation not affected by pause
    const gameTimeMs$ = interval(Constants.TICK_RATE_MS).pipe(
        withLatestFrom(pauseFlag$),
        filter(([, paused]) => !paused),
        scan(time => time + Constants.TICK_RATE_MS, 0),
        startWith(0),
        share(),
    );

    /**
     * Pipe spawning observable that creates pipes at the times specified
     * in the csv file (map.csv).
     */
    const pipeList = pipeCsv(csvContents),
        pipes$ = from(pipeList).pipe(
            mergeMap(createPipe =>
                gameTimeMs$.pipe(
                    filter(t => t >= createPipe.time * 1000),
                    take(1),
                    map(
                        () =>
                            (s: State): State => ({
                                ...s,
                                pipes: [
                                    ...s.pipes,
                                    {
                                        id: s.nextPipeId,
                                        x: Viewport.CANVAS_WIDTH,
                                        gapY: createPipe.gapY,
                                        gapHeight: createPipe.gapHeight,
                                        time: createPipe.time,
                                        scored: false,
                                        fouled: false,
                                    },
                                ],
                                nextPipeId: s.nextPipeId + 1,
                                generatedPipes: s.generatedPipes + 1,
                            }),
                    ),
                ),
            ),
        );

    // Merge all reducers into the immutable `State` stream
    return merge(tick$, flap$, pipes$, pause$, resume$).pipe(
        scan((s, reducer) => reducer(s), {
            ...initialState,
            totalPipes: pipeList.length,
        }),
    );
};

// The following simply runs your main function on window load.
// Make sure to leave it in place.
// You should not need to change this, beware if you are.
if (typeof window !== "undefined") {
    const { protocol, hostname, port } = new URL(import.meta.url);
    const baseUrl = `${protocol}//${hostname}${port ? `:${port}` : ""}`;
    const csvUrl = `${baseUrl}/assets/map.csv`;

    // prevent Space from scrolling
    window.addEventListener("keydown", e => {
        if (e.code === "Space") e.preventDefault();
    });

    // Get the file from URL
    const csv$ = fromFetch(csvUrl).pipe(
        switchMap(response => {
            if (response.ok) {
                return response.text();
            } else {
                throw new Error(`Fetch error: ${response.status}`);
            }
        }),
        catchError(err => {
            console.error("Error fetching the CSV file:", err);
            throw err;
        }),
    );

    // Observable: wait for first user click
    const click$ = fromEvent(document.body, "mousedown").pipe(take(1)),
        // Ensure restart when user click the restart button
        restartButton = document.querySelector<SVGElement>("#restart")!,
        resumeButton = document.querySelector<SVGElement>("#resume")!,
        restart$ = fromEvent<MouseEvent>(restartButton, "click"),
        resumeClick$ = fromEvent<MouseEvent>(resumeButton, "click"),
        gameStart$ = merge(click$, restart$),
        /**
         * Ghost Birb display system that shows previous game attempts
         * Uses ReplaySubject to store up to 50 previous game recordings
         */
        previousGame$ = new ReplaySubject<Observable<number>>(50),
        svg = document.querySelector("#svgCanvas") as SVGElement,
        ghostBirbImg = document.querySelector("#ghostBirb") as SVGImageElement;

    // Hide ghost birb initially
    ghostBirbImg.setAttribute("visibility", "hidden");

    /**
     * Creates a ghost birb element for a specific run id
     */
    const ghostBirbID = "ghostBirbID",
        ghostBirb =
            document.getElementById(ghostBirbID) ??
            (() => {
                const frame = createSvgElement(svg.namespaceURI, "g", {
                    id: ghostBirbID,
                });
                svg.appendChild(frame);
                return frame;
            })(),
        // Ensure the ghost birb image run with the given run id
        ensureGhostBirbId = (id: number): SVGElement => {
            const showed = document.querySelector<SVGElement>(`#ghost-${id}`);
            if (showed) {
                return showed;
            }
            // Clone template and configure as ghost
            const gBirb = ghostBirbImg.cloneNode(true) as SVGImageElement;
            gBirb.id = `ghost-${id}`;
            ghostBirb.appendChild(gBirb);
            return gBirb;
        },
        // Create a ghost birb
        drawGhostBirbs = (id: number, y: number) => {
            const ghostBirbNode = ensureGhostBirbId(id),
                ghostBirbY = String(y - Birb.HEIGHT / 2);
            ghostBirbNode.setAttribute("y", ghostBirbY);
            ghostBirbNode.setAttribute("visibility", "visible");
        },
        // Remove a ghost birb for run 'id'
        removeGhostBirb = (id: number) => {
            document.getElementById(`ghost-${id}`)?.remove();
        };

    // Main game observable chain
    // For the ghost birb render part, I acknowledge the use of ChatGPT
    csv$.pipe(
        switchMap(contents =>
            // On click - start the game
            gameStart$.pipe(
                switchMap(() => {
                    const /**
                         * Core game state stream
                         * shared to prevent duplication subscription
                         */
                        gameplay$ = state$(contents, resumeClick$).pipe(
                            share(),
                        ),
                        /**
                         * End of game play (game over or win)
                         * Only once per game
                         */
                        end$ = gameplay$.pipe(
                            filter(s => s.gameEnd || s.gameWin),
                            take(1),
                        ),
                        // ReplaySubject buffers all positions for later replay
                        trace = new ReplaySubject<number>(
                            Constants.TRACE_BUFFER,
                        ),
                        /**
                         * Record current game for ghost birb playback
                         */
                        record$ = interval(Constants.TICK_RATE_MS).pipe(
                            withLatestFrom(gameplay$), // get latest game state
                            filter(([, s]) => !s.paused),
                            map(([, s]) => s.birbPos),
                            tap(y => trace.next(y)), // side effect
                            takeUntil(end$), // record until game end
                        ),
                        /**
                         * When game ends, save the recording
                         */
                        showRun$ = end$.pipe(
                            tap(() => {
                                trace.complete();
                                previousGame$.next(trace);
                            }),
                        ),
                        /**
                         * Render current game state to DOM
                         */
                        render$ = gameplay$.pipe(tap(render())),
                        /**
                         * Assign unique IDs to each ghost birb.
                         * Ensure the first run start at the id '0'.
                         */
                        id$ = previousGame$.pipe(scan(n => n + 1, -1)),
                        /**
                         * Combine recording with their IDs
                         */
                        ghostBirbEntries$ = zip(previousGame$, id$).pipe(
                            map(([rec, id]) => ({ rec, id })),
                        ),
                        // Only tick when no paused
                        ghostBirbTick$ = interval(Constants.TICK_RATE_MS).pipe(
                            withLatestFrom(gameplay$),
                            filter(([, s]) => !s.paused),
                        ),
                        /**
                         * Combine and create playback streams
                         * for all ghost birbs.
                         * It will pause automatically because zip
                         * with ghostBirbTick$
                         */
                        ghostBirbFrames$ = ghostBirbEntries$.pipe(
                            mergeMap(({ rec, id }) =>
                                zip(rec, ghostBirbTick$).pipe(
                                    map(([y]) => ({ id, y })),
                                    takeUntil(end$),
                                    tap({
                                        complete: () => removeGhostBirb(id),
                                    }), // Clear ghost birb when reach previous end position
                                ),
                            ),
                            share(),
                        ),
                        /**
                         * Render ghost birb positions to DOM
                         */
                        ghostBirbRender$ = ghostBirbFrames$.pipe(
                            tap(({ id, y }) => drawGhostBirbs(id, y)),
                        );

                    // Run all side effects
                    return merge(render$, record$, showRun$, ghostBirbRender$);
                }),
            ),
        ),
    ).subscribe();
}
