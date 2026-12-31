from src.pgpipe import enrich_domains as d


def test_board_link_must_be_this_companys_board():
    k = d.board_key("https://boards.greenhouse.io/acme")
    assert k == "greenhouse.io|acme"
    assert d.links_to('<a href="https://job-boards.greenhouse.io/acme/jobs/1">', k)
    assert d.links_to('<script src="https://boards.greenhouse.io/embed/job_board/js?for=acme">', k)
    assert not d.links_to('<a href="https://boards.greenhouse.io/acmebank">', k)
    w = d.board_key("https://acme.wd5.myworkdayjobs.com/en-US/Careers")
    assert d.links_to('<a href="https://acme.wd5.myworkdayjobs.com/Careers">', w)
    assert not d.links_to('<a href="https://other.wd5.myworkdayjobs.com/Careers">', w)


def test_names():
    assert "acmerobotics.com" in d.candidates("acme-robotics", "Acme Robotics Inc.")
    assert d.candidates("acme-ai", "acme.ai")[0] == "acme.ai"
    assert d.distinctive("Acme Robotics") and not d.distinctive("Target")
    assert d.title_names("<title>Home | Acme Robotics</title>", "Acme Robotics Ltd")
    assert not d.title_names("<title>Acme Roboticsworld</title>", "Acme Robotics")
