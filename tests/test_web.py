"""The web page (web/) and its image, checked as files: no browser, no Docker.

What matters here is what keeps the page safe and the deployment honest:
- nothing the server sends is ever turned into HTML (file names are chosen
  by users), and the page runs no inline script or style, so the
  Content-Security-Policy can forbid both
- every answer carries the security headers
- uploads and downloads stream through nginx (no buffering, no size cap)
- the build's version reaches /web-version, so a refresh after a deployment
  shows it
"""
import os
import re
from html.parser import HTMLParser

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def read(*parts):
    with open(os.path.join(ROOT, *parts), encoding="utf-8") as f:
        return f.read()


@pytest.fixture(scope="module")
def script():
    return read("web", "static", "app.js")


@pytest.fixture(scope="module")
def template():
    return read("web", "nginx", "default.conf.template")


class _Page(HTMLParser):
    """Collects what the Content-Security-Policy would block."""

    def __init__(self):
        super().__init__()
        self.scripts, self.inline_code, self.styles, self.handlers, self.links = [], [], [], [], []
        self._in_script = False

    def handle_starttag(self, tag, attrs):
        attrs = dict(attrs)
        if tag == "script":
            self.scripts.append(attrs.get("src"))
            self._in_script = True
        if "style" in attrs:
            self.styles.append(tag)
        self.handlers += [name for name in attrs if name.startswith("on")]
        for name in ("src", "href"):
            if attrs.get(name):
                self.links.append(attrs[name])

    def handle_endtag(self, tag):
        if tag == "script":
            self._in_script = False

    def handle_data(self, data):
        if self._in_script and data.strip():
            self.inline_code.append(data)


class TestPage:
    def test_the_page_runs_only_its_own_script_and_no_inline_code(self):
        page = _Page()
        page.feed(read("web", "static", "index.html"))
        assert page.scripts == ["app.js"]
        assert page.inline_code == [] and page.handlers == [] and page.styles == []
        assert all(not re.match(r"^(https?:)?//", link) for link in page.links), "everything comes from here"

    def test_server_data_is_never_turned_into_html(self, script):
        for sink in ("innerHTML", "outerHTML", "insertAdjacentHTML", "document.write", "eval(", "new Function"):
            assert sink not in script, f"app.js uses {sink}"

    def test_no_inline_style_is_set_as_an_attribute(self, script):
        # element.style.width = ... is fine under the policy; a style="" attribute is not
        assert not re.search(r"setAttribute\(\s*['\"]style", script)
        assert not re.search(r"\bstyle:\s", script)

    def test_the_key_lives_only_in_the_tab_and_only_travels_in_the_authorization_header(self, script):
        assert "localStorage" not in script and "document.cookie" not in script
        assert "sessionStorage" in script
        assert not re.search(r"[?&](key|api_key|token)=", script)
        assert script.count("Authorization") >= 2          # fetch and the upload request

    def test_every_page_element_the_script_uses_exists(self, script):
        ids = set(re.findall(r'id="([^"]+)"', read("web", "static", "index.html")))
        used = set(re.findall(r'\$\("([^"]+)"\)', script)) | {f"tab-{t}" for t in ("files", "activity", "cluster")}
        assert used <= ids, f"missing in index.html: {sorted(used - ids)}"


class TestNginx:
    def test_every_location_sends_the_security_headers(self, template):
        locations = re.findall(r"location\s+(=\s*)?(\S+)\s*\{(.*?)\n    \}", template, re.S)
        assert locations
        for _, path, body in locations:
            if path == "/healthz":
                continue
            assert "include snippets/security-headers.conf;" in body, f"location {path} has no security headers"

    def test_the_security_headers(self):
        headers = read("web", "nginx", "security-headers.conf")
        csp = re.search(r'Content-Security-Policy "([^"]+)"', headers).group(1)
        for directive in ("default-src 'self'", "script-src 'self'", "style-src 'self'", "object-src 'none'",
                          "frame-ancestors 'none'"):
            assert directive in csp
        assert "'unsafe-inline'" not in csp and "'unsafe-eval'" not in csp
        for name in ("X-Content-Type-Options", "X-Frame-Options", "Referrer-Policy"):
            assert name in headers
        lines = [l for l in headers.splitlines() if l.startswith("add_header")]
        assert lines and all(l.endswith(" always;") for l in lines)      # also on error answers

    def test_uploads_and_downloads_stream_through(self, template):
        api = re.search(r"location /api/ \{(.*?)\n    \}", template, re.S).group(1)
        for line in ("client_max_body_size 0;", "proxy_request_buffering off;", "proxy_buffering off;"):
            assert line in api
        assert "X-Forwarded-For $proxy_add_x_forwarded_for" in api

    def test_the_page_is_revalidated_on_every_load(self, template):
        root = re.search(r"location / \{(.*?)\n    \}", template, re.S).group(1)
        assert 'Cache-Control "no-cache"' in root

    def test_the_controller_is_looked_up_again_when_its_address_changes(self, template):
        assert re.search(r"resolver \$\{NGINX_LOCAL_RESOLVERS\} valid=\d+s", template)
        assert "set $controller ${CONTROLLER_URL};" in template and "proxy_pass $controller;" in template

    def test_requests_are_logged_as_json_with_the_shared_fields(self, template):
        fmt = "".join(re.findall(r"'([^']*)'", re.search(r"log_format objstore_json(.*?);\n", template, re.S).group(1)))
        for field in ('"@timestamp"', '"service":"web"', '"event":"http.request"', '"status"', '"path"'):
            assert field in fmt
        assert "server_tokens off;" in template

    def test_every_variable_of_the_template_has_a_value_in_the_image(self, template):
        # envsubst only replaces variables that are set: one without a value
        # would reach nginx as the literal text ${NAME}
        dockerfile = read("Dockerfile.web")
        for name in set(re.findall(r"\$\{(\w+)\}", template)) - {"NGINX_LOCAL_RESOLVERS"}:
            assert re.search(rf"(^|\s){name}=", dockerfile, re.M), f"{name} has no default in Dockerfile.web"


class TestImage:
    def test_nginx_runs_as_a_non_root_user_with_a_health_check(self):
        dockerfile = read("Dockerfile.web")
        assert re.search(r"^FROM nginxinc/nginx-unprivileged:\S+", dockerfile, re.M)
        assert "HEALTHCHECK" in dockerfile and "/healthz" in dockerfile
        for arg in ("APP_VERSION", "GIT_COMMIT", "BUILD_NUMBER", "BUILD_DATE"):
            assert re.search(rf"^ARG {arg}=", dockerfile, re.M)

    def test_only_the_web_folder_goes_into_the_image(self):
        lines = [l.strip() for l in read("Dockerfile.web.dockerignore").splitlines()
                 if l.strip() and not l.startswith("#")]
        assert lines == ["*", "!web/"]

    def test_compose_starts_the_page_next_to_the_controller(self):
        compose = read("docker-compose.yml")
        assert re.search(r"^  web:\s*$", compose, re.M)
        assert re.search(r"&web_port\s+\$\{WEB_PORT:-8000\}", compose)
        web = compose[compose.index("\n  web:"):compose.index("\n  client1:")]
        assert "CONTROLLER_URL: http://controller:5000" in web and "target: 8080" in web
