import { execFileSync } from "node:child_process";
import { randomUUID } from "node:crypto";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { createServer } from "node:https";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";

export const NAMESPACE = "mail";
export const AUDIENCE = "keeper";
export const SHAPES = "pod-shapes";

export interface FakePod {
  name: string;
  uid: string;
  /** What the kubelet would mount for the keeper's audience; replace it as the kubelet does. */
  token: string;
  serviceAccount: string;
  spec: Record<string, unknown>;
  ip: string;
}

export interface FakeKubernetes {
  port: number;
  /** PEM of the authority behind its certificate. */
  ca: string;
  /** The keeper's own token for the API server. */
  keeperToken: string;
  pods: Map<string, FakePod>;
  /** Method and path of each request that was let in. */
  requests: string[];
  shapes: Record<string, { serviceAccount: string; ports: number[]; pod: object }>;
  /** Stop answering, as an API server that is being replaced does. */
  down: boolean;
  close(): Promise<void>;
}

/** The pod template a chart would write for a role. */
export function podSpec(role: string, port: number): Record<string, unknown> {
  return {
    serviceAccountName: role,
    automountServiceAccountToken: false,
    containers: [
      {
        name: role,
        image: `${role}:1`,
        env: [{ name: "POSTIMAP_KEEPER_RECIPIENT_PORT", value: String(port) }],
        volumeMounts: [{ name: "keeper-token", mountPath: "/var/run/secrets/keeper" }],
      },
    ],
    volumes: [
      {
        name: "keeper-token",
        projected: {
          sources: [
            { serviceAccountToken: { audience: AUDIENCE, expirationSeconds: 3600, path: "token" } },
          ],
        },
      },
    ],
  };
}

/** What the API server adds to a template when a pod is made from it. */
function withDefaults(spec: Record<string, unknown>): Record<string, unknown> {
  const containers = spec.containers as Record<string, unknown>[];
  const volumes = spec.volumes as { name: string; projected: object }[];
  return {
    ...spec,
    dnsPolicy: "ClusterFirst",
    enableServiceLinks: true,
    nodeName: "node-1",
    restartPolicy: "Always",
    containers: containers.map((container) => ({
      ...container,
      imagePullPolicy: "IfNotPresent",
      resources: {},
      terminationMessagePath: "/dev/termination-log",
    })),
    volumes: volumes.map((volume) => ({
      ...volume,
      projected: { ...volume.projected, defaultMode: 420 },
    })),
  };
}

/**
 * The three things the keeper asks an API server, over TLS and only with the keeper's own
 * token, answered in the form a real one answers (`TokenReview` with the pod a token is bound
 * to, the pod as it lives, a ConfigMap).
 */
export async function startFakeKubernetes(): Promise<FakeKubernetes> {
  const folder = mkdtempSync(join(tmpdir(), "fake-kubernetes-"));
  execFileSync(
    "openssl",
    [
      ...["req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1", "-nodes"],
      ...["-keyout", join(folder, "key"), "-out", join(folder, "crt"), "-days", "2"],
      ...["-subj", "/CN=kubernetes", "-addext", "subjectAltName=IP:127.0.0.1"],
      ...["-addext", "keyUsage=critical,digitalSignature,keyCertSign"],
    ],
    { stdio: "ignore" },
  );
  const ca = readFileSync(join(folder, "crt"), "utf8");
  const key = readFileSync(join(folder, "key"), "utf8");
  rmSync(folder, { recursive: true });

  const api: FakeKubernetes = {
    port: 0,
    ca,
    keeperToken: randomUUID(),
    pods: new Map(),
    requests: [],
    shapes: {},
    down: false,
    close: async () => {},
  };

  function review(token: string, audiences: string[]): object {
    const pod = [...api.pods.values()].find((candidate) => candidate.token === token);
    if (!pod || !audiences.includes(AUDIENCE)) {
      return { user: {}, error: "[invalid bearer token, token lookup failed]" };
    }
    return {
      authenticated: true,
      user: {
        username: `system:serviceaccount:${NAMESPACE}:${pod.serviceAccount}`,
        uid: randomUUID(),
        groups: [
          "system:serviceaccounts",
          `system:serviceaccounts:${NAMESPACE}`,
          "system:authenticated",
        ],
        extra: {
          "authentication.kubernetes.io/node-name": ["node-1"],
          "authentication.kubernetes.io/pod-name": [pod.name],
          "authentication.kubernetes.io/pod-uid": [pod.uid],
        },
      },
      audiences: [AUDIENCE],
    };
  }

  function answer(method: string, path: string, body: string): [number, object] {
    if (method === "POST" && path === "/apis/authentication.k8s.io/v1/tokenreviews") {
      const asked = JSON.parse(body);
      return [201, { ...asked, status: review(asked.spec.token, asked.spec.audiences ?? []) }];
    }
    const [, kind, name] = path.match(`^/api/v1/namespaces/${NAMESPACE}/(\\w+)/([\\w-]+)$`) ?? [];
    const pod = kind === "pods" ? api.pods.get(name) : undefined;
    if (method === "GET" && pod) {
      return [
        200,
        {
          apiVersion: "v1",
          kind: "Pod",
          metadata: { name, namespace: NAMESPACE, uid: pod.uid, resourceVersion: "1" },
          spec: withDefaults(pod.spec),
          status: { phase: "Running", podIP: pod.ip, podIPs: [{ ip: pod.ip }] },
        },
      ];
    }
    if (method === "GET" && kind === "configmaps" && name === SHAPES) {
      const data = { "shapes.json": JSON.stringify(api.shapes) };
      return [200, { apiVersion: "v1", kind: "ConfigMap", metadata: { name }, data }];
    }
    return [404, { apiVersion: "v1", kind: "Status", status: "Failure", code: 404 }];
  }

  const server = createServer({ cert: ca, key }, async (req, res) => {
    const chunks: Buffer[] = [];
    for await (const chunk of req) chunks.push(chunk as Buffer);
    if (api.down) {
      req.socket.destroy();
      return;
    }
    if (req.headers.authorization !== `Bearer ${api.keeperToken}`) {
      res.writeHead(401).end("{}");
      return;
    }
    api.requests.push(`${req.method} ${req.url}`);
    const [status, reply] = answer(
      req.method ?? "",
      req.url ?? "",
      Buffer.concat(chunks).toString(),
    );
    res.writeHead(status, { "content-type": "application/json" }).end(JSON.stringify(reply));
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  api.port = (server.address() as AddressInfo).port;
  api.close = () => {
    server.closeAllConnections();
    return new Promise((resolve) => server.close(() => resolve()));
  };
  return api;
}
