package queue_test

import (
	"context"
	"flag"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/faustbrian/go-queue/v2/queuetest"
	"github.com/faustbrian/go-queue/v2/typed"
)

// signupService is application code that takes the publisher it dispatches to.
type signupService struct{ jobs typed.Publisher }

func (s signupService) Register(ctx context.Context, address string) error {
	return typed.Dispatch(ctx, s.jobs, sendWelcome, welcomeEmail{Address: address})
}

// TestCookbookTestingDispatchedJobs is the runnable snippet of the cookbook's
// testing recipe: the recorder replaces the publisher, so the test asserts what
// was pushed without generated mocks or a backend.
func TestCookbookTestingDispatchedJobs(t *testing.T) {
	recorder := queuetest.NewRecorder()
	service := signupService{jobs: recorder}

	if err := service.Register(t.Context(), "ada@example.com"); err != nil {
		t.Fatal(err)
	}

	queuetest.AssertPushed(t, recorder, sendWelcome, func(email welcomeEmail) bool {
		return email.Address == "ada@example.com"
	})
	queuetest.AssertPushedTimes(t, recorder, sendWelcome, 1)
}

// TestCookbookCheckingRetryBehavior is the runnable snippet of the cookbook's
// handler-failure recipe.
func TestCookbookCheckingRetryBehavior(t *testing.T) {
	registry := typed.NewRegistry()
	if err := typed.Register(registry, chargeCardJob, chargeCardHandler); err != nil {
		t.Fatal(err)
	}

	queuetest.Attempt(t.Context(), registry, chargeCardJob, chargeCard{PaymentID: "pay-1", Cents: 0}).
		AssertTerminal(t)
	queuetest.Attempt(t.Context(), registry, chargeCardJob, chargeCard{PaymentID: "busy", Cents: 100}).
		AssertRetryable(t)
}

var updateCookbook = flag.Bool("update-cookbook", false,
	"rewrite the snippets in docs/cookbook.md from the cookbook examples and tests")

var cookbookSnippet = regexp.MustCompile("(?s)<!-- snippet: ([^ ]+?)(?: with ([^ ]+?))? -->\n```go\n(.*?)```\n")

// TestCookbookSnippetsMatchTheirExamples keeps every cookbook recipe's snippet
// identical to the compiled example or test it names, so the documented code
// is the code that runs. Run with -update-cookbook to rewrite the snippets.
func TestCookbookSnippetsMatchTheirExamples(t *testing.T) {
	declarations, bodies := cookbookSources(t, "cookbook_example_test.go", "cookbook_test.go")
	path := filepath.Join("docs", "cookbook.md")
	document, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}

	recipes := strings.Count(string(document), "\n## ")
	snippets := 0
	var problems []string
	rewritten := cookbookSnippet.ReplaceAllStringFunc(string(document), func(block string) string {
		snippets++
		match := cookbookSnippet.FindStringSubmatch(block)
		body, ok := bodies[match[1]]
		if !ok {
			problems = append(problems, "unknown snippet "+match[1])
			return block
		}
		var parts []string
		if match[2] != "" {
			for _, name := range strings.Split(match[2], ",") {
				declaration, ok := declarations[name]
				if !ok {
					problems = append(problems, "unknown declaration "+name)
					continue
				}
				parts = append(parts, declaration)
			}
		}
		parts = append(parts, body)
		want := strings.Join(parts, "\n\n") + "\n"
		if want != match[3] && !*updateCookbook {
			problems = append(problems, "snippet "+match[1]+" differs from its source")
		}
		return strings.Replace(block, "```go\n"+match[3], "```go\n"+want, 1)
	})
	if snippets != recipes {
		problems = append(problems, fmt.Sprintf("%d recipes but %d snippets", recipes, snippets))
	}
	if *updateCookbook && len(problems) == 0 {
		if err := os.WriteFile(path, []byte(rewritten), 0o600); err != nil {
			t.Fatal(err)
		}
		return
	}
	for _, problem := range problems {
		t.Error(problem)
	}
	if len(problems) != 0 {
		t.Log("run go test -run TestCookbookSnippetsMatchTheirExamples -update-cookbook to rewrite them")
	}
}

// cookbookSources returns the source of each top-level declaration, keyed by
// name or Receiver.Method, and each function's body without its Output block.
func cookbookSources(t *testing.T, files ...string) (map[string]string, map[string]string) {
	t.Helper()
	declarations := map[string]string{}
	bodies := map[string]string{}
	fileSet := token.NewFileSet()
	for _, file := range files {
		source, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		parsed, err := parser.ParseFile(fileSet, file, source, parser.ParseComments)
		if err != nil {
			t.Fatal(err)
		}
		text := func(from, to token.Pos) string {
			return string(source[fileSet.Position(from).Offset:fileSet.Position(to).Offset])
		}
		for _, declaration := range parsed.Decls {
			switch declaration := declaration.(type) {
			case *ast.GenDecl:
				for _, spec := range declaration.Specs {
					switch spec := spec.(type) {
					case *ast.TypeSpec:
						declarations[spec.Name.Name] = text(declaration.Pos(), declaration.End())
					case *ast.ValueSpec:
						for _, name := range spec.Names {
							declarations[name.Name] = text(declaration.Pos(), declaration.End())
						}
					}
				}
			case *ast.FuncDecl:
				name := declaration.Name.Name
				if declaration.Recv != nil {
					receiver := declaration.Recv.List[0].Type
					if star, ok := receiver.(*ast.StarExpr); ok {
						receiver = star.X
					}
					name = receiver.(*ast.Ident).Name + "." + name
				}
				declarations[name] = text(declaration.Pos(), declaration.End())
				bodies[name] = functionBody(text(declaration.Body.Lbrace+1, declaration.Body.Rbrace))
			}
		}
	}
	return declarations, bodies
}

func functionBody(source string) string {
	var lines []string
	for _, line := range strings.Split(strings.TrimPrefix(source, "\n"), "\n") {
		if strings.HasPrefix(strings.TrimSpace(line), "// Output:") {
			break
		}
		lines = append(lines, strings.TrimPrefix(line, "\t"))
	}
	return strings.TrimRight(strings.Join(lines, "\n"), "\n\t ")
}
