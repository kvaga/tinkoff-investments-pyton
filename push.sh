function push(){
    if [ -z "$1" ]; then
        echo "Usage: $0 \"Commit message\""
        return 1
    fi
    rm -r lib/__pycache__/
    git add *
    git add -f lib/ && \
    git commit -m "$1" && \
    git status && \
    git push
}
push $@
